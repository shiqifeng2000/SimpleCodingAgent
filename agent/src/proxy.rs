use actix_web::{HttpRequest, HttpResponse, web};
use anyhow::Result;
use bytes::BytesMut;
use common::{
    eerr,
    errors::JError,
    utils::{OPENAI_BASE_URL, OPENAI_PROXY_URL},
};
use std::{str::FromStr, sync::Arc};
use tokio::sync::mpsc;
use tokio_stream::{StreamExt, wrappers::UnboundedReceiverStream};

pub async fn openai_proxy(
    req: HttpRequest,
    mut payload: web::Payload,
    client: web::Data<reqwest::Client>,
) -> Result<HttpResponse, JError> {
    let req_method = req.method();
    let req_query = req.uri().query();
    let mut req_path = req.uri().path().to_owned();
    log::info!(target:"http", "Requesting HTTP {req_path}");
    if let Some(p) = OPENAI_PROXY_URL
        .as_ref()
        .map(|v| url::Url::parse(v).ok())
        .unwrap_or(None)
    {
        if let Some(u) = req_path.strip_prefix(p.path()) {
            req_path = u.to_owned();
        }
    }
    let mut new_url = url::Url::parse(&*OPENAI_BASE_URL).map_err(|e| eerr!("{e}"))?;
    let new_url_path = new_url.path();
    new_url.set_path(&format!("{new_url_path}{req_path}"));
    new_url.set_query(req_query);
    log::info!(target:"http", "Requesting HTTP {new_url} METHOD {req_method}");
    let mut header_map = reqwest::header::HeaderMap::new();
    for (name, value) in req.headers() {
        let k = name.as_str();
        let v = value.to_str().unwrap_or("");
        log::info!(target:"http", "📦 Request header: <{k}> value <{v}>");
        let name1 =
            reqwest::header::HeaderName::from_bytes(k.as_bytes()).map_err(|e| eerr!("{e}"))?;
        let value1 =
            reqwest::header::HeaderValue::from_bytes(value.as_bytes()).map_err(|e| eerr!("{e}"))?;
        if k != "content-length" {
            header_map.append(name1, value1);
        }
    }

    let (tx, rx) = mpsc::unbounded_channel();

    // let body_stream = payload.map(move |chunk| match chunk {
    //     Ok(bytes) => {
    //         log::info!(target:"http", "📦 Request body: <{}>", String::from_utf8_lossy(&bytes));
    //         Ok(bytes)
    //     }
    //     Err(e) => {
    //         // log::error!(target:"http", "payload error: {e}");
    //         Err(std::io::Error::new(
    //             std::io::ErrorKind::Other,
    //             "payload error",
    //         ))
    //     }
    // });

    actix_web::rt::spawn(async move {
        let mut cache = BytesMut::new();
        while let Some(chunk) = payload.next().await {
            if let Ok(c) = &chunk {
                cache.extend_from_slice(c);
            }
            let _ = tx.send(chunk);
        }
        log::info!(target:"http", "📦 Request body: <{}>", String::from_utf8_lossy(&cache));
    });

    println!("11",);
    let forwarded_req = client
        .request(
            reqwest::Method::from_bytes(req_method.as_str().as_bytes())
                .map_err(|e| eerr!("{e}"))?,
            new_url,
        )
        .headers(header_map)
        // .body(cache.freeze());
        // .body(reqwest::Body::wrap_stream(body_stream));
        .body(reqwest::Body::wrap_stream(UnboundedReceiverStream::new(rx)));
    println!("22");
    let res = forwarded_req
        .send()
        .await
        .map_err(actix_web::error::ErrorInternalServerError);
    println!("33 {res:?}");
    let res = res?;
    let res_status = res.status();
    let res_headers = res.headers().clone();
    for (name, value) in &res_headers {
        log::info!(target:"http", "👀 Response header: <{}> value <{:?}>", name.as_str(), value.to_str());
    }
    let is_gzip = res_headers
        .get("content-encoding")
        .map(|v| v.eq("gzip"))
        .unwrap_or(false);
    let datas = if is_gzip {
        Some(Arc::new(std::sync::Mutex::new(vec![])))
    } else {
        None
    };
    println!("44");
    let res_stream = res.bytes_stream();
    let mapped_stream = res_stream.map(move |chunk| {
               if let Ok(ref c) = chunk {
            if let Some(d) = &datas {
                use std::io::Read;
                let mut b = d.lock().unwrap();
                b.extend_from_slice(c);
                let mut decoder = flate2::read::GzDecoder::new(b.as_slice());
                let mut decompressed = Vec::new();
                if let Ok(_n) = decoder.read_to_end(&mut decompressed) {
                    if let Ok(decompressed_str) = std::str::from_utf8(&decompressed) {
                        log::info!(target:"http", "👀 Response body from gzip: <{}>", decompressed_str);
                    }
                };
            } else if let Ok(s) = std::str::from_utf8(c) {
                log::info!(target:"http", "👀 Response body: <{s}>");
            }
        }
        chunk
    });

    let mut client_resp = HttpResponse::build(
        actix_web::http::StatusCode::from_u16(res_status.as_u16()).map_err(|e| eerr!("{e}"))?,
    );

    // Remove `Connection` as per
    // https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Connection#Directives
    for (header_name, header_value) in res_headers.iter().filter(|(h, _)| *h != "connection") {
        client_resp.insert_header((
            actix_web::http::header::HeaderName::from_bytes(header_name.as_ref()).unwrap(),
            actix_web::http::header::HeaderValue::from_bytes(header_value.as_ref()).unwrap(),
        ));
    }

    Ok(client_resp.streaming(mapped_stream))
}

// // A simple wrapper to log when the stream finishes
// struct InspectStream<S> {
//     inner: S,
//     buffer: BytesMut,
// }

// impl<S, E> futures::Stream for InspectStream<S>
// where
//     S: futures::Stream<Item = std::result::Result<Bytes, E>> + Unpin,
// {
//     type Item = std::result::Result<Bytes, E>;

//     fn poll_next(
//         mut self: std::pin::Pin<&mut Self>,
//         cx: &mut std::task::Context<'_>,
//     ) -> std::task::Poll<Option<Self::Item>> {
//         match futures::Stream::poll_next(std::pin::Pin::new(&mut self.inner), cx) {
//             std::task::Poll::Ready(Some(Ok(bytes))) => {
//                 self.buffer.extend_from_slice(&bytes);
//                 std::task::Poll::Ready(Some(Ok(bytes)))
//             }
//             std::task::Poll::Ready(None) => {
//                 log::info!(target:"http", "👀 Response body: {}", String::from_utf8_lossy(&self.buffer));
//                 std::task::Poll::Ready(None)
//             }
//             other => other,
//         }
//     }
// }

// async fn log_reqwest_res(res: reqwest::Response) -> Result<reqwest::Response> {
//     let status = res.status();
//     let headers = res.headers().clone();
//     for (name, value) in &headers {
//         log::info!(target:"http", "👀 Response header: <{}> value <{:?}>", name.as_str(), value.to_str());
//     }
//     let is_gzip = headers
//         .get("content-encoding")
//         .map(|v| v.eq("gzip"))
//         .unwrap_or(false);
//     let is_stream = headers
//         .get("content-type")
//         .map(|v| {
//             v.to_str()
//                 .map(|s| s.contains("application/json"))
//                 .unwrap_or(false)
//         })
//         .unwrap_or(false);
//     if is_stream {
//         let bytes = res.bytes().await.unwrap_or_default();
//         log::info!(target:"http", "👀 Response body: <{}>", String::from_utf8_lossy(&bytes));

//         return Ok(reqwest::Response::from(
//             http::Response::builder()
//                 .status(status)
//                 .headers(headers)
//                 .body(reqwest::Body::from(bytes))?,
//         ));
//     }
//     let stream = resp.bytes_stream();

//     // Wrap stream into axum Body
//     let datas = if is_gzip {
//         Some(Arc::new(std::sync::Mutex::new(vec![])))
//     } else {
//         None
//     };

//     let stream = stream.map(move |chunk| {
//         if let Ok(ref c) = chunk {
//             if let Some(d) = &datas {
//                 use std::io::Read;
//                 let mut b = d.lock().unwrap();
//                 b.extend_from_slice(c);
//                 let mut decoder = flate2::read::GzDecoder::new(b.as_slice());
//                 let mut decompressed = Vec::new();
//                 if let Ok(n) = decoder.read_to_end(&mut decompressed) {
//                     if let Ok(decompressed_str) = std::str::from_utf8(&decompressed) {
//                         log::info!(target:"http", "👀 Response body from gzip: <{}>", decompressed_str);
//                     }
//                 };
//             } else if let Ok(s) = std::str::from_utf8(c) {
//                 log::info!(target:"http", "👀 Response body: <{s}>");
//             }
//         }
//         chunk
//     });
//     let body = reqwest::Body::wrap_stream(stream);
//     Ok(Response::from(
//         http::Response::builder()
//             .status(status)
//             .headers(headers)
//             .body(body)?,
//     ))
// }
