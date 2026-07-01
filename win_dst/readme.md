## Agent 目前计划开发接口
### phase 1:
- start_session 新建会话
- end_session 结束会话
- ask_question 用户提问 或者 用户回答/澄清大模型疑问
- change_config 更改openai配置或者工作目录

### phase 2:
- list_tools 显示所有工具
- call_tool 强制执行某工具
- get_prompt 显示提示词

### phase 3:
- add_followup_question 用户补充提问
- analysis 分析项目
- summary 总结当前会话
- summary_range 总结某个区间会话
- revert_to 回滚到检查点
- memorize 记忆，默认创建检查点


## Agent Websocket 接口
- start_task 新建会话任务，可以传入session_id，如果不传agent会自行创建一个sid; id是请求id，用于异步请求下区分其他请求的设计
```
upstream:
{
    "id": <Uuid, Optional>
    "type": <String>, ("start_session")

    "session_id": <Uuid, Optional>,
    "request": <String>,
}
```

- 同意/不同意执行某工具
```
// 如果反馈feedback有值，则视为补充内容，agent会自动将该内容插入当前执行的工具调用链之后，作为新消息供大模型处理
upstream:
{
    "id": <Uuid, Optional>
    "type": <String, Optional>, ("toggle_tool_approval")
    
    "tools": List<String>,
    "approved": <bool>, 
    "remember": <bool>, 
    "feedbck": <String, Optional>, 
}
```

- 启用/禁止执行某工具
```
upstream:
{
    "id": <Uuid, Optional>
    "type": <String, Optional>, ("toggle_tool_enable")
    
    "tools": List<String>,
    "enabled": <bool>, 
}
```

- end_task，结束会话，结束会话必须传入 session_id， 结束会话只会在当前流式请求结束之后中断下一个链式操作
```
upstream:
{
    "id": <Uuid, Optional>
    "type": <String>, ("end_task")

    "session_id": <Uuid>,
    "reason": <String, Optional>,
}
```



- followup，补充用户请求，如果当前工具进行链式操作时，会在当前执行的工具得出结果后插入新的用户提示词，然后交给大模型继续处理; 如果当前执行工具执行后自动退出，则该次插言操作无效
```
upstream:
{
    "id": <Uuid, Optional>
    "type": <String>, ("followup")

    "followup": <String>,
}
```

- reconfig 更改openai配置或者工作目录，可以选择是否重值会话，默认否，如果不传值则不更改
```
upstream:
{
    "id": <Uuid, Optional>
    "type": <String>, ("reconfig")

    "workspace": <String, Optional>,
    "lang": <String, Optional>,
    "memory_file": <String, Optional>,
    "reset": <bool, Optional>,
}
```

- toggle_tool_approval 是否同意某些工具的执行，可以选择是否记忆避免下次再次确认
```
upstream:
{
    "id": <Uuid, Optional>
    "type": <String>, ("toggle_tool_approval")

    "tools": List<String>,
    "approved": bool,
    "remember": bool,
    "feedback": <String, Optional>,
}
```

- toggle_tool_enable 是否启用某些工具的执行
```
upstream:
{
    "id": <Uuid, Optional>
    "type": <String>, ("toggle_tool_enable")

    "tools": List<String>,
    "enabled": bool,
}
```

- setup_predefined_prompts 自定义提示词
```
upstream:
{
    "id": <Uuid, Optional>
    "type": <String>, ("setup_predefined_prompts")

    "prompts": List<PredefinePrompt>,
}
/// 其中PredefinePrompt结构为
struct PredefinePrompt {
    pub role: String,
    pub prompt: String,
}
```

- list_inner_tools 返回内置所有工具
```
upstream:
{
    "id": <Uuid, Optional>
    "type": <String>, ("list_inner_tools")
}

downstream:
{
    "id": <Uuid, Optional>
    "type": <String>, ("msg_list_inner_tools")

    "content": List<AgentTool>,  
}
/// 其中 AgentTool结构为
AgentTool {
    pub name: String,
    pub description: Option<String>,
    pub input_schema: json::Value,
    pub output_schema: Option<json::Value>,
}
```

- mcp_list_tools 返回所有mcp工具，以哈希表分组，每个mcp server一个工具树组
```
upstream:
{
    "id": <Uuid, Optional>
    "type": <String>, ("mcp_list_tools")
}

downstream:
{
    "id": <Uuid, Optional>
    "type": <String>, ("msg_mcp_list_tools")

    "content": HashMap<String, List<AgentTool>>,  
}
```

- mcp_list_prompts 返回所有mcp提示词，以哈希表分组，每个mcp server一个提示词树组
```
upstream:
{
    "id": <Uuid, Optional>
    "type": <String>, ("mcp_list_prompts")
}

downstream:
{
    "id": <Uuid, Optional>
    "type": <String>, ("msg_mcp_list_prompts")

    "content": HashMap<String, List<Prompt>>,  
}
/// 其中Prompt结构为
Prompt {
    pub name: String,
    pub title: Option<String>,
    pub description: Option<String>,
    pub arguments: Option<Vec<PromptArgument>>,
    pub icons: Option<Vec<Icon>>, 
}
/// 其中PromptArgument结构为
pub struct PromptArgument {
    pub name: String,
    pub title: Option<String>,
    pub description: Option<String>,
    pub required: Option<bool>,
}
/// Icon不常用可无视
```

- mcp_get_prompts 返回所有mcp提示词，以哈希表分组，每个mcp server一个提示词树组
```
upstream:
{
    "id": <Uuid, Optional>
    "type": <String>, ("mcp_get_prompts")

    "mcp_args": <String>,
}

downstream:
{
    "id": <Uuid, Optional>
    "type": <String>, ("msg_mcp_get_prompts")

    "content": <GetPromptResult>,  
}
/// 其中GetPromptResult结构为
struct GetPromptResult {
    pub description: Option<String>,
    pub messages: Vec<PromptMessage>,
}
/// 其中PromptMessage结构为
pub struct PromptMessage {
    pub role: PromptMessageRole,
    pub content: PromptMessageContent,
}
/// 其中PromptMessageRole为枚举，只能为 user / assistant
/// 其中PromptMessageContent为枚举，可以为 Text->String, Image->base64图片结构体, Resource-> 矢量数据
```

- list_tool_states 返回所有工具状态，状态包括自动确认和启用状态
```
upstream:
{
    "id": <Uuid, Optional>
    "type": <String>, ("list_tool_states")
}

downstream:
{
    "id": <Uuid, Optional>
    "type": <String>, ("msg_list_tool_states")

    "content": <List<ToolState>>,  
}
/// 其中ToolState结构为
struct ToolState {
     name: String,
    auto_approve: Option<bool>,
    disabled: Option<bool>,
}
```

- list_predefined_prompts 返回所有工具状态，状态包括自动确认和启用状态
```
upstream:
{
    "id": <Uuid, Optional>
    "type": <String>, ("list_predefined_prompts")
}

downstream:
{
    "id": <Uuid, Optional>
    "type": <String>, ("msg_list_predefined_prompts")

    "content": <List<PredefinePrompt>>,  
}

```

- 主动推送事件 
```
downstream:

Ready 系统就绪:
{
    "id": <Uuid, Optional>
    "type": <String>, ("ready")
    "content": <Uuid>, // session_id
}


Error 系统异常:
{
    "id": <Uuid, Optional>
    "type": <String>, ("error")
    "session_id": <unsigned int>,
    "content": {
        "reason": <String>,
        "retrying": <bool, Optional>,
    },    
}

Stop 任务结束:
{
    "id": <Uuid, Optional>
    "type": <String>, ("task_stop")
    "content": <Uuid>, // task_id
}

Content 大模型返回描述性流式内容:
{
    "id": <Uuid, Optional>
    "type": <String, Optional>, ("task_stream_content")
    "content": {
        "text": <String>
        "id": <String>,
        "tid": <Uuid>,
    },  
}

Toolcall 大模型返回工具类流式内容:
{
    "id": <Uuid, Optional>
    "type": <String, Optional>, ("task_stream_toolcall")
    "content": {
        "tid": <Uuid>,
        "id": <String>,
        "toolcall_id": <String>,
        "name": <String>,
        "args": <String>,
    },  
}

task_toolcall_confirm 大模型返回工具调用请求，目前所有工具都需要确认操作，发出toolcall_confirm后该会话进入阻塞态，如果超时则继续工具链:
{
    "id": <Uuid, Optional>
    "type": <String, Optional>, ("task_toolcall_confirm")
    "content": {
        "tid": <Uuid>,
        "id": <String>,
        "toolcall_id": <String>,
        "name": <String>,
    }, 
}

stream_toolcall_output 工具调用结果，有可能是流式，取决于工具链:
{
    "id": <Uuid, Optional>
    "type": <String, Optional>, ("stream_toolcall_output")
    "content": {
        "tid": <Uuid>,
        "id": <String>,
        "toolcall_id": <String>,
        "text": <String>,
    }, 
}

stream_toolcall_error 工具调用异常:
{
    "id": <Uuid, Optional>
    "type": <String, Optional>, ("stream_toolcall_error")
    "content": {
        "tid": <Uuid>,
        "id": <String>,
        "toolcall_id": <String>,
        "error": <String>,
    }, 
}


Usage token 消耗量总结， 一般在一轮对话结束后触发:
{
    "id": <Uuid, Optional>
    "type": <String, Optional>, ("usage")
    "content": {
        "tid": <Uuid>,
        "usage": <CompletionUsage>,
    }
}

/// 其中CompletionUsage结构数据为
pub struct CompletionUsage {
    pub prompt_tokens: u32,
    pub completion_tokens: u32,
    pub total_tokens: u32,
    pub prompt_tokens_details: Option<PromptTokensDetails>,
    pub completion_tokens_details: Option<CompletionTokensDetails>,
}
/// 其中PromptTokensDetails结构数据为
pub struct PromptTokensDetails {
    pub audio_tokens: Option<u32>,
    pub cached_tokens: Option<u32>,
}
/// 其中CompletionTokensDetails结构数据为
pub struct CompletionTokensDetails {
    pub accepted_prediction_tokens: Option<u32>,
    pub audio_tokens: Option<u32>,
    pub reasoning_tokens: Option<u32>,
    pub rejected_prediction_tokens: Option<u32>,
}

```

<!-- - toolcall_confirm_response 对执行工具的反馈，默认反馈toolcall_response为空则为同意，如果传值，则等同于ask_question
```
upstream:
{
    "type": <String, Optional>, ("toolcall_confirm_response")
    "session_id": <unsigned int>,
    "chat_id": <unsigned int>,
    "toolcall_id": <String>,
    "toolcall_response": <String, Optional>,
}
``` -->