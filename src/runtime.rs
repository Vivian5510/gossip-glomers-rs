use crate::protocol::Envelope;
use anyhow::{anyhow, Context, Result};
use serde::Deserialize;
use serde_json::Value;
use std::io::{self, stdout, BufRead, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct Runtime {
    node_id: Option<String>,
    node_ids: Vec<String>,
    next_msg_id: Arc<AtomicU64>,
}

pub trait Handler {
    fn on_init(&mut self, _rt: &Runtime) -> Result<()> {
        Ok(())
    }

    fn on_request(&mut self, rt: &Runtime, req: Envelope<Value>) -> Result<()>;

    fn on_response(&mut self, _rt: &Runtime, _resp: Envelope<Value>) -> Result<()> {
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
struct InitBody {
    node_id: String,
    node_ids: Vec<String>,
}

impl Runtime {
    pub fn run<H: Handler>(mut handler: H) -> Result<()> {
        let stdin = io::stdin();
        let mut rt = Runtime {
            node_id: None,
            node_ids: Vec::new(),
            next_msg_id: Arc::new(AtomicU64::new(0)),
        };

        for line in stdin.lock().lines() {
            let line = line?;
            let message: Envelope<Value> = serde_json::from_str(&line).context("invalid json message")?;
            
            if body_in_reply_to(&message.body).is_some() {
                handler.on_response(&mut rt, message)?;
            } else {
                match body_type(&message.body) {
                    Some("init") => {
                        let init: InitBody = serde_json::from_value(message.body.clone()).context("invalid init body")?;
                        rt.node_id = Some(init.node_id);
                        rt.node_ids = init.node_ids;
                        handler.on_init(&rt)?;
                        rt.response(
                            &message,
                            serde_json::json!({ "type": "init_ok" })
                        )?;
                    }
                    _ => handler.on_request(&rt, message)?
                }
            }
        }

        Ok(())
    }

    pub fn response<T: serde::Serialize>(&self, req: &Envelope<Value>, body: T) -> Result<()> {
        let msg_id = body_msg_id(&req.body).ok_or_else(|| anyhow!("body missing u64 field: msg_id"))?;

        let mut body = serde_json::to_value(body)?;
        let obj = body
            .as_object_mut()
            .ok_or_else(|| anyhow!("body must be object"))?;
        
        obj.insert("in_reply_to".to_string(), Value::from(msg_id));

        self.send(req.src.clone(), body)?;

        Ok(())
    }

    pub fn request<T: serde::Serialize>(&self, dst: &str, body: T) -> Result<()> {
        let msg_id = self.alloc_msg_id();

        let mut body = serde_json::to_value(body)?;

        let obj = body
            .as_object_mut()
            .ok_or_else(|| anyhow!("request body must be object"))?;

        obj.insert("msg_id".to_string(), Value::from(msg_id));

        self.send(dst.to_string(), body)?;

        Ok(())
    }

    fn send(&self, dst: String, body: Value) -> Result<()> {
        let src = self.node_id.clone().ok_or_else(|| anyhow!("node not initialized"))?;

        let message = Envelope { src, dst, body};

        let mut out = stdout().lock();
        serde_json::to_writer(&mut out, &message)?;
        out.write_all(b"\n")?;
        out.flush()?;

        Ok(())
    }

    pub fn node_ids(&self) -> &[String] {
        &self.node_ids
    }

    fn alloc_msg_id(&self) -> u64 {
        self.next_msg_id.fetch_add(1, Ordering::Relaxed)
    }
}

pub fn body_type(body: &Value) -> Option<&str> {
    body.get("type").and_then(Value::as_str)
}

pub fn body_msg_id(body: &Value) -> Option<u64> {
    body.get("msg_id").and_then(Value::as_u64)
}

pub fn body_in_reply_to(body: &Value) -> Option<u64> {
    body.get("in_reply_to").and_then(Value::as_u64)
}
