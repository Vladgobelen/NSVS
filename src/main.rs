use std::{
    net::{UdpSocket, SocketAddr},
    time::{Instant, Duration},
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};
use uuid::Uuid;

const CLIENT_TIMEOUT: Duration = Duration::from_secs(60);
const BUFFER_SIZE: usize = 4000;
const MAX_DUPLICATE_CHECK: usize = 1000;
const CLIENT_ID_LEN: usize = 16;
const REGISTER_PREFIX: &[u8] = b"REGISTER:";

struct ClientInfo {
    addr: SocketAddr,
    last_seen: Instant,
    last_sequence_numbers: HashSet<(Uuid, u32)>, 
}

fn main() -> std::io::Result<()> {
    println!("[SERVER] Starting UDP voice server with ClientID support...");
    
    let socket = UdpSocket::bind("0.0.0.0:38592")?;
    socket.set_nonblocking(false)?; 
    socket.set_read_timeout(Some(Duration::from_millis(10)))?; 
    
    println!("[SERVER] Listening on {}", socket.local_addr()?);
    
    let clients: Arc<Mutex<HashMap<Uuid, ClientInfo>>> = Arc::new(Mutex::new(HashMap::new()));
    let mut buf = [0u8; BUFFER_SIZE];
    let mut packet_count = 0;
    
    println!("[SERVER] Ready for connections. Waiting for clients...");
    
    loop {
        match socket.recv_from(&mut buf) {
            Ok((size, addr)) => {
                packet_count += 1;
                
                if size > REGISTER_PREFIX.len() && &buf[..REGISTER_PREFIX.len()] == REGISTER_PREFIX {
                    if size == REGISTER_PREFIX.len() + CLIENT_ID_LEN {
                        let client_id_bytes: [u8; CLIENT_ID_LEN] = buf[REGISTER_PREFIX.len()..REGISTER_PREFIX.len() + CLIENT_ID_LEN].try_into().unwrap();
                        let client_id = Uuid::from_bytes(client_id_bytes);
                        
                        let mut clients_guard = clients.lock().unwrap();
                        clients_guard.entry(client_id).and_modify(|e| {
                            e.addr = addr;
                            e.last_seen = Instant::now();
                            println!("[SERVER] Client {} re-registered from {}", client_id, addr);
                        }).or_insert_with(|| {
                            println!("[SERVER] New client registered: {} from {}", client_id, addr);
                            ClientInfo {
                                addr,
                                last_seen: Instant::now(),
                                last_sequence_numbers: HashSet::with_capacity(MAX_DUPLICATE_CHECK),
                            }
                        });
                    } else {
                        println!("[WARNING] Malformed registration packet from {}", addr);
                    }
                    continue;
                }

                if size < CLIENT_ID_LEN + 4 {
                    if size <= 1 {
                         // Keep-alive пакеты не пересылаем
                         continue;
                    }
                    println!("[WARNING] Unidentified short packet ({} bytes) from {}", size, addr);
                    continue;
                }

                let sender_id_bytes: [u8; CLIENT_ID_LEN] = buf[..CLIENT_ID_LEN].try_into().unwrap();
                let sender_id = Uuid::from_bytes(sender_id_bytes);
                let payload_start = CLIENT_ID_LEN;

                let is_registered = {
                    let clients_guard = clients.lock().unwrap();
                    clients_guard.contains_key(&sender_id)
                };

                if !is_registered {
                    println!("[WARNING] Packet from unregistered client {} ({}).", sender_id, addr);
                    continue;
                }

                {
                    let mut clients_guard = clients.lock().unwrap();
                    if let Some(client_info) = clients_guard.get_mut(&sender_id) {
                        client_info.addr = addr;
                        client_info.last_seen = Instant::now();
                    } else {
                        println!("[WARNING] Client info disappeared after check for {}", sender_id);
                        continue;
                    }
                }

                let is_duplicate = if size > payload_start + 4 {
                    let seq_num_bytes: [u8; 4] = buf[payload_start..payload_start + 4].try_into().unwrap();
                    let seq_num = u32::from_be_bytes(seq_num_bytes);
                    
                    let mut clients_guard = clients.lock().unwrap();
                    if let Some(client_info) = clients_guard.get_mut(&sender_id) {
                        let key = (sender_id, seq_num);
                        if client_info.last_sequence_numbers.contains(&key) {
                            true
                        } else {
                            client_info.last_sequence_numbers.insert(key);
                            if client_info.last_sequence_numbers.len() > MAX_DUPLICATE_CHECK * 2 {
                                client_info.last_sequence_numbers.clear();
                                println!("[SERVER] Cleared duplicate check buffer for client {}", sender_id);
                            }
                            false
                        }
                    } else {
                        false
                    }
                } else {
                    false
                };

                if is_duplicate {
                    let _seq_num = u32::from_be_bytes(buf[payload_start..payload_start + 4].try_into().unwrap_or([0; 4]));
                    println!("[DUPLICATE] Ignored duplicate packet #{} from client {} ({})", 
                        _seq_num, sender_id, addr
                    );
                    continue;
                }

                if size > payload_start + 4 {
                    println!("[SERVER] Packet #{}: {} bytes (payload: {} bytes) from client {} ({})", 
                        packet_count, size, size - payload_start, sender_id, addr);

                    let clients_guard = clients.lock().unwrap();
                    for (client_id, client_info) in clients_guard.iter() {
                        if *client_id != sender_id {
                            let mut forward_buf = Vec::with_capacity(CLIENT_ID_LEN + size - payload_start);
                            forward_buf.extend_from_slice(&sender_id_bytes);
                            forward_buf.extend_from_slice(&buf[payload_start..size]);

                            match socket.send_to(&forward_buf, client_info.addr) {
                                Ok(_sent) => {
                                    // println!("[FORWARD] {} bytes to {} (from client {})", _sent, client_info.addr, sender_id);
                                }
                                Err(e) => {
                                    eprintln!("[ERROR] Error sending to {}: {}", client_info.addr, e);
                                }
                            }
                        }
                    }
                }
            }
            Err(e) => {
                if e.kind() == std::io::ErrorKind::WouldBlock || e.kind() == std::io::ErrorKind::TimedOut {
                    // Нормальная ситуация - таймаут
                } else {
                    eprintln!("[ERROR] Receive error: {}", e);
                }
            }
        }
        
        if packet_count % 100 == 0 {
             let mut to_remove = Vec::new();
             let clients_guard = clients.lock().unwrap();
             for (client_id, client_info) in clients_guard.iter() {
                 if client_info.last_seen.elapsed() > CLIENT_TIMEOUT {
                     to_remove.push(*client_id);
                 }
             }
             drop(clients_guard);

             if !to_remove.is_empty() {
                 let mut clients_guard_mut = clients.lock().unwrap();
                 for client_id in to_remove {
                     clients_guard_mut.remove(&client_id);
                     println!("[SERVER] Client {} timed out and removed", client_id);
                 }
             }
        }
    }
}