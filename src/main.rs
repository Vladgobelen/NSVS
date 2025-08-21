// src/main.rs
use std::{
    net::{UdpSocket, SocketAddr},
    time::{Instant, Duration},
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    fs::{self, OpenOptions, File},
    io::Write,
};
use uuid::Uuid;

// --- Добавлено для логирования ---
const LOG_FILE_NAME: &str = "server.log";
const LOG_FILE_NAME_OLD: &str = "server.log.1";
const MAX_LOG_SIZE_BYTES: u64 = 5 * 1024 * 1024; // 5 MB
// --- Конец добавленного для логирования ---

const CLIENT_TIMEOUT: Duration = Duration::from_secs(60);
const BUFFER_SIZE: usize = 4000;
const MAX_DUPLICATE_CHECK: usize = 1000;
const CLIENT_ID_LEN: usize = 16;
const REGISTER_PREFIX: &[u8] = b"REGISTER:";

// --- Добавлено для логирования ---
struct Logger {
    file_path: String,
    old_path: String,
    max_size: u64,
    file: Option<File>,
}

impl Logger {
    fn new(path: &str, old_path: &str, max_size: u64) -> std::io::Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?;
        
        Ok(Logger {
            file_path: path.to_string(),
            old_path: old_path.to_string(),
            max_size,
            file: Some(file),
        })
    }

    fn log(&mut self, message: &str) -> std::io::Result<()> {
        let timestamp = chrono::Local::now().format("%Y-%m-%d %H:%M:%S%.3f");
        let log_line = format!("[{}] {}\n", timestamp, message);
        
        // Проверяем размер файла перед записью
        if let Ok(metadata) = fs::metadata(&self.file_path) {
            if metadata.len() > self.max_size {
                // 1. Закрываем текущий файл
                if let Some(mut file) = self.file.take() {
                    file.flush()?;
                }
                
                // 2. Удаляем старый архивный файл
                let _ = fs::remove_file(&self.old_path);
                
                // 3. Переименовываем текущий лог в архивный
                let _ = fs::rename(&self.file_path, &self.old_path);
                
                // 4. Открываем новый файл
                let new_file = OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&self.file_path)?;
                self.file = Some(new_file);
            }
        }
        
        // Записываем в файл
        if let Some(file) = &mut self.file {
             file.write_all(log_line.as_bytes())?;
             file.flush()?;
        }
        
        Ok(())
    }
}
// --- Конец добавленного для логирования ---

struct ClientInfo {
    addr: SocketAddr,
    last_seen: Instant,
    last_sequence_numbers: HashSet<(Uuid, u32)>, 
}

fn main() -> std::io::Result<()> {
    // --- Инициализация логгера ---
    let mut logger = Logger::new(LOG_FILE_NAME, LOG_FILE_NAME_OLD, MAX_LOG_SIZE_BYTES)?;
    logger.log("[SERVER] Starting UDP voice server with ClientID support...")?;
    // --- Конец инициализации логгера ---

    println!("[SERVER] Starting UDP voice server with ClientID support...");
    let socket = UdpSocket::bind("0.0.0.0:38592")?;
    socket.set_nonblocking(false)?; 
    socket.set_read_timeout(Some(Duration::from_millis(10)))?; 
    logger.log(&format!("[SERVER] Listening on {}", socket.local_addr()?))?;
    println!("[SERVER] Listening on {}", socket.local_addr()?);

    let clients: Arc<Mutex<HashMap<Uuid, ClientInfo>>> = Arc::new(Mutex::new(HashMap::new()));
    let mut buf = [0u8; BUFFER_SIZE];
    let mut packet_count = 0;

    logger.log("[SERVER] Ready for connections. Waiting for clients...")?;
    println!("[SERVER] Ready for connections. Waiting for clients...");

    loop {
        match socket.recv_from(&mut buf) {
            Ok((size, addr)) => {
                packet_count += 1;

                // Обработка регистрационного пакета
                if size > REGISTER_PREFIX.len() && &buf[..REGISTER_PREFIX.len()] == REGISTER_PREFIX {
                    if size == REGISTER_PREFIX.len() + CLIENT_ID_LEN {
                        let client_id_bytes: [u8; CLIENT_ID_LEN] = buf[REGISTER_PREFIX.len()..REGISTER_PREFIX.len() + CLIENT_ID_LEN].try_into().unwrap();
                        let client_id = Uuid::from_bytes(client_id_bytes);
                        let mut clients_guard = clients.lock().unwrap();
                        let is_new = !clients_guard.contains_key(&client_id);
                        clients_guard.entry(client_id).and_modify(|e| {
                            e.addr = addr;
                            e.last_seen = Instant::now();
                            logger.log(&format!("[SERVER] Client {} re-registered from {}", client_id, addr)).unwrap_or(());
                            println!("[SERVER] Client {} re-registered from {}", client_id, addr);
                        }).or_insert_with(|| {
                            logger.log(&format!("[SERVER] New client registered: {} from {}", client_id, addr)).unwrap_or(());
                            println!("[SERVER] New client registered: {} from {}", client_id, addr);
                            ClientInfo {
                                addr,
                                last_seen: Instant::now(),
                                last_sequence_numbers: HashSet::with_capacity(MAX_DUPLICATE_CHECK),
                            }
                        });
                        // Логируем регистрацию только если это новый клиент или каждые 100 регистраций
                        if is_new || packet_count % 100 == 0 { 
                             logger.log(&format!("[REG] Packet #{}, Client {} ({})", packet_count, client_id, addr)).unwrap_or(());
                        }
                    } else {
                        logger.log(&format!("[WARNING] Malformed registration packet (size: {}) from {}", size, addr)).unwrap_or(());
                        println!("[WARNING] Malformed registration packet from {}", addr);
                    }
                    continue;
                }

                // Обработка пакетов от зарегистрированных клиентов
                if size < CLIENT_ID_LEN + 4 {
                    // Это может быть keep-alive или другой короткий пакет
                    // Проверяем, является ли отправитель зарегистрированным клиентом
                    if size <= 1 {
                        // Keep-alive пакет. Проверим, от кого он.
                        let clients_guard = clients.lock().unwrap();
                        let sender_opt = clients_guard.iter().find(|(_, info)| info.addr == addr).map(|(id, _)| *id);
                        drop(clients_guard);

                        if let Some(sender_id) = sender_opt {
                            // Обновляем last_seen для отправителя keep-alive
                            let mut clients_guard = clients.lock().unwrap();
                            if let Some(client_info) = clients_guard.get_mut(&sender_id) {
                                client_info.last_seen = Instant::now();
                                // Логируем keep-alive каждые 1000 пакетов или при отладке
                                // if packet_count % 1000 == 0 {
                                //     logger.log(&format!("[KEEPALIVE] Updated last_seen for client {} ({})", sender_id, addr)).unwrap_or(());
                                // }
                                // println!("[KEEPALIVE] Updated last_seen for client {} ({})", sender_id, addr);
                            }
                        }
                        // println!("[KEEPALIVE] Received keep-alive from {}", addr);
                    } else {
                        logger.log(&format!("[WARNING] Unidentified short packet ({} bytes) from {}", size, addr)).unwrap_or(());
                        println!("[WARNING] Unidentified short packet ({} bytes) from {}", size, addr);
                    }
                    continue;
                }

                // Пакет с данными от клиента
                let sender_id_bytes: [u8; CLIENT_ID_LEN] = buf[..CLIENT_ID_LEN].try_into().unwrap();
                let sender_id = Uuid::from_bytes(sender_id_bytes);
                let payload_start = CLIENT_ID_LEN;

                // Проверка регистрации клиента
                let is_registered = {
                    let clients_guard = clients.lock().unwrap();
                    clients_guard.contains_key(&sender_id)
                };
                if !is_registered {
                    logger.log(&format!("[WARNING] Packet from unregistered client {} ({}).", sender_id, addr)).unwrap_or(());
                    println!("[WARNING] Packet from unregistered client {} ({}).", sender_id, addr);
                    continue;
                }

                // Обновление адреса и времени последней активности клиента
                {
                    let mut clients_guard = clients.lock().unwrap();
                    if let Some(client_info) = clients_guard.get_mut(&sender_id) {
                        client_info.addr = addr;
                        client_info.last_seen = Instant::now();
                    } else {
                        logger.log(&format!("[WARNING] Client info disappeared after check for {}", sender_id)).unwrap_or(());
                        println!("[WARNING] Client info disappeared after check for {}", sender_id);
                        continue;
                    }
                }

                // Проверка на дубликаты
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
                                logger.log(&format!("[SERVER] Cleared duplicate check buffer for client {}", sender_id)).unwrap_or(());
                                println!("[SERVER] Cleared duplicate check buffer for client {}", sender_id);
                            }
                            false
                        }
                    } else {
                        false // Не должно произойти
                    }
                } else {
                    false
                };

                if is_duplicate {
                    let _seq_num = u32::from_be_bytes(buf[payload_start..payload_start + 4].try_into().unwrap_or([0; 4]));
                    // Логируем дубликаты только каждые 100 или при отладке
                    // if packet_count % 100 == 0 {
                    //     logger.log(&format!("[DUPLICATE] Ignored duplicate packet #{} from client {} ({})", _seq_num, sender_id, addr)).unwrap_or(());
                    // }
                    // println!("[DUPLICATE] Ignored duplicate packet #{} from client {} ({})", _seq_num, sender_id, addr);
                    continue;
                }

                // Пересылка пакета другим клиентам
                if size > payload_start + 4 {
                    // Логируем каждый 100-й пакет данных для снижения спама
                    if packet_count % 100 == 0 {
                        logger.log(&format!("[SERVER] Packet #{}: {} bytes (payload: {} bytes) from client {} ({})", 
                            packet_count, size, size - payload_start, sender_id, addr
                        )).unwrap_or(());
                    }
                    // println!("[SERVER] Packet #{}: {} bytes (payload: {} bytes) from client {} ({})", 
                    //     packet_count, size, size - payload_start, sender_id, addr);
                    
                    let clients_guard = clients.lock().unwrap();
                    let mut forward_count = 0;
                    for (client_id, client_info) in clients_guard.iter() {
                        if *client_id != sender_id {
                            let mut forward_buf = Vec::with_capacity(CLIENT_ID_LEN + size - payload_start);
                            forward_buf.extend_from_slice(&sender_id_bytes);
                            forward_buf.extend_from_slice(&buf[payload_start..size]);
                            match socket.send_to(&forward_buf, client_info.addr) {
                                Ok(_sent) => {
                                    forward_count += 1;
                                    // println!("[FORWARD] {} bytes to {} (from client {})", _sent, client_info.addr, sender_id);
                                }
                                Err(e) => {
                                    logger.log(&format!("[ERROR] Error sending to {}: {}", client_info.addr, e)).unwrap_or(());
                                    eprintln!("[ERROR] Error sending to {}: {}", client_info.addr, e);
                                }
                            }
                        }
                    }
                    drop(clients_guard); // Освобождаем блокировку как можно раньше
                    
                    // Логируем количество пересланных пакетов каждые 100 пакетов
                    if packet_count % 100 == 0 && forward_count > 0 {
                         logger.log(&format!("[FORWARD] Packet #{} forwarded to {} client(s)", packet_count, forward_count)).unwrap_or(());
                    }
                }
            }
            Err(e) => {
                if e.kind() == std::io::ErrorKind::WouldBlock || e.kind() == std::io::ErrorKind::TimedOut {
                    // Нормальная ситуация - таймаут
                } else {
                    logger.log(&format!("[ERROR] Receive error: {}", e)).unwrap_or(());
                    eprintln!("[ERROR] Receive error: {}", e);
                }
            }
        }

        // Проверка таймаутов клиентов
        if packet_count % 1000 == 0 {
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
                 for client_id in &to_remove {
                     clients_guard_mut.remove(client_id);
                     logger.log(&format!("[SERVER] Client {} timed out and removed", client_id)).unwrap_or(());
                     println!("[SERVER] Client {} timed out and removed", client_id);
                 }
                 drop(clients_guard_mut); // Освобождаем блокировку
                 
                 logger.log(&format!("[TIMEOUT] {} client(s) timed out and removed", to_remove.len())).unwrap_or(());
             }
        }
        
        // Логируем общую статистику каждые 5000 пакетов
        if packet_count % 5000 == 0 {
            let client_count = clients.lock().unwrap().len();
            logger.log(&format!("[STATS] Packet #{}, Connected clients: {}", packet_count, client_count)).unwrap_or(());
            // println!("[STATS] Packet #{}, Connected clients: {}", packet_count, client_count);
        }
    }
}