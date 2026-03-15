// UDP networking
use crate::network::Connection;
use crate::network::ProcessedData;
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
pub struct UdpConnection {
    pub local_ip: String,
    pub local_port: u16,
    pub remote_ip: String,
    pub remote_port: u16,
    pub remote_addr: String,
    pub socket: Arc<UdpSocket>,
    pub receiver: mpsc::Receiver<UdpEvent>,
    data_handler: Option<Box<dyn Fn(Bytes) -> ProcessedData + Send + Sync>>,
}

pub enum UdpEvent {
    Listening(SocketAddr),
    Message(Bytes, SocketAddr),
}

#[async_trait]
impl Connection for UdpConnection {
    async fn send(&mut self, data: &[u8]) -> io::Result<usize> {
        self.socket.send_to(data, &self.remote_addr).await
    }
    async fn receive(&mut self) -> Option<ProcessedData> {
        loop {
            match self.receiver.recv().await {
                // 情况 A：收到真实的业务数据包
                Some(UdpEvent::Message(raw_data, _sender_addr)) => {
                    if let Some(handler) = &self.data_handler {
                        return Some(handler(raw_data));
                    } else {
                        println!("⚠️ 警告: 收到了数据，但未配置 data_handler。");
                        continue;
                    }
                }

                // 情况 B：收到底层状态通知
                Some(UdpEvent::Listening(addr)) => {
                    println!("🚀 UDP 模块内部事件: 正在监听 {}", addr);
                    continue;
                }

                // 情况 C：底层任务崩溃或通道被关闭
                None => {
                    println!("🛑 UDP 接收通道已关闭");
                    return None;
                }
            }
        }
    }
}

impl UdpConnection {
    pub async fn init(
        local_ip: String,
        local_port: u16,
        remote_ip: String,
        remote_port: u16,
    ) -> Self {
        let addr = format!("{}:{}", local_ip, local_port);
        let remote_addr = format!("{}:{}", remote_ip, remote_port);
        let socket = UdpSocket::bind(addr).await.expect("无法绑定本地端口");
        let bound_addr = socket.local_addr().expect("无法获取本地绑定地址");
        let socket = Arc::new(socket);
        let socket_clone = Arc::clone(&socket);

        let (tx, rx) = mpsc::channel::<UdpEvent>(100);

        tokio::spawn(async move {
            if tx.send(UdpEvent::Listening(bound_addr)).await.is_err() {
                return;
            }

            // 零拷贝：动态内存池
            let mut buf = BytesMut::with_capacity(65536);

            loop {
                // recv_buf_from 直接将网卡数据写入 BytesMut
                match socket_clone.recv_buf_from(&mut buf).await {
                    Ok((_len, sender_addr)) => {
                        // split() 切割出刚刚收到的数据，freeze() 将其冻结为只读 Bytes
                        // 这是一个 O(1) 复杂度的极速操作，不发生内存拷贝
                        let data = buf.split().freeze();

                        // 打包丢进传送带
                        let event = UdpEvent::Message(data, sender_addr);
                        if tx.send(event).await.is_err() {
                            break; // 消费者已断开，退出死循环
                        }
                    }
                    Err(e) => {
                        println!("UDP 底层接收错误: {}", e);
                    }
                }
            }
        });

        Self {
            local_ip: (local_ip),
            local_port: (local_port),
            remote_ip: (remote_ip),
            remote_port: (remote_port),
            remote_addr,
            data_handler: None,
            receiver: rx,
            socket: socket,
        }
    }
}
