// Network module

pub enum Transport {
    UDP,
    WebSocket,
}

use async_trait::async_trait;
use bytes::Bytes;
use std::io;
#[async_trait]
pub trait Connection {
    async fn send(&mut self, data: &[u8]) -> io::Result<usize>;
    async fn receive(&mut self) -> Option<ProcessedData>;
}

pub enum ProcessedData {
    Bytes(Bytes),            // 高频二进制数据，零拷贝
    String(String),          // 文本数据
    Json(serde_json::Value), // 需要结构化的数据
}

pub mod controller;
pub mod udp;
pub mod websocket;
