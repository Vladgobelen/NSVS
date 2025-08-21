use std::{
    net::{UdpSocket, SocketAddr},
    time::{Instant, Duration},
    collections::HashMap,
    thread,
    str,
};

const CLIENT_TIMEOUT: Duration = Duration::from_secs(60); // Увеличенный таймаут для неактивных клиентов
const BUFFER_SIZE: usize = 4000;
const MAX_DUPLICATE_CHECK: usize = 100; // Максимальное количество последних sequence numbers для проверки

struct ClientInfo {
    last_seen: Instant,
    last_sequence_numbers: Vec<u32>, // Хранение последних sequence numbers для проверки дубликатов
}

fn main() -> std::io::Result<()> {
    println!("[SERVER] Starting UDP voice server with debug...");
    
    // Создаем сокет
    let socket = UdpSocket::bind("0.0.0.0:38592")?;
    socket.set_nonblocking(true)?;  // Сделать неблокирующим
    println!("[SERVER] Listening on {}", socket.local_addr()?);
    
    let mut clients = HashMap::<SocketAddr, ClientInfo>::new();
    let mut buf = [0u8; BUFFER_SIZE];
    let mut packet_count = 0;
    
    println!("[SERVER] Ready for connections. Waiting for clients...");
    
    loop {
        // Получение пакетов
        match socket.recv_from(&mut buf) {
            Ok((size, addr)) => {
                packet_count += 1;
                
                // Обновление информации о клиенте или регистрация нового клиента
                let client_info = clients.entry(addr)
                    .or_insert_with(|| {
                        println!("[SERVER] New client connected: {}", addr);
                        ClientInfo {
                            last_seen: Instant::now(),
                            last_sequence_numbers: Vec::with_capacity(MAX_DUPLICATE_CHECK),
                        }
                    });
                
                client_info.last_seen = Instant::now();
                
                // Расширенная отладка
                println!("[SERVER] Packet #{}: {} bytes from {}", packet_count, size, addr);
                
                // Детальный вывод содержимого пакета
                let packet_type = if size == 1 {
                    if buf[0] == 0x01 {
                        "Silence"
                    } else {
                        "Keep-alive"
                    }
                } else if size <= 10 {
                    "Control"
                } else {
                    "Voice"
                };
                
                // Hex-дамп первых 16 байт
                let mut hex_dump = String::with_capacity(64);
                for i in 0..size.min(16) {
                    hex_dump.push_str(&format!("{:02X} ", buf[i]));
                }
                if size > 16 {
                    hex_dump.push_str("...");
                }
                
                // Попытка интерпретации как текста (для отладки)
                let text_preview = if size > 1 && buf[0].is_ascii() {
                    let text_end = buf[..size].iter()
                        .position(|&b| !b.is_ascii() && b != b' ' && b != b'\n' && b != b'\r')
                        .unwrap_or(size);
                    
                    match str::from_utf8(&buf[0..text_end.min(32)]) {
                        Ok(s) if !s.trim().is_empty() => format!("Text: '{}'", s.trim()),
                        _ => "Binary data".to_string(),
                    }
                } else {
                    "Binary data".to_string()
                };
                
                println!("[DEBUG] Type: {}, Hex: {}, {}", packet_type, hex_dump, text_preview);
                
                // Проверка на дубликаты для голосовых пакетов
                let is_duplicate = if size > 4 {
                    let seq_num = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
                    
                    // Проверяем, не является ли этот sequence number дубликатом
                    if client_info.last_sequence_numbers.contains(&seq_num) {
                        true
                    } else {
                        // Добавляем sequence number в список последних
                        client_info.last_sequence_numbers.push(seq_num);
                        
                        // Ограничиваем размер списка
                        if client_info.last_sequence_numbers.len() > MAX_DUPLICATE_CHECK {
                            client_info.last_sequence_numbers.remove(0);
                        }
                        
                        false
                    }
                } else {
                    false
                };
                
                if is_duplicate {
                    println!("[DUPLICATE] Ignored duplicate packet #{} from {}", 
                            u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]), addr);
                    continue;
                }
                
                // Пересылка всех пакетов кроме keep-alive (>1 байт)
                if size > 1 {
                    // Собираем адреса для пересылки заранее
                    let client_addrs: Vec<SocketAddr> = clients.keys().cloned().collect();
                    
                    for client_addr in client_addrs {
                        // КРИТИЧЕСКАЯ ИСПРАВЛЕНИЕ: отправляем ТОЛЬКО другим клиентам
                        if client_addr != addr {
                            match socket.send_to(&buf[..size], &client_addr) {
                                Ok(sent) => {
                                    // Добавлено указание отправителя для диагностики
                                    println!("[FORWARD] {} bytes to {} (from {})", sent, client_addr, addr);
                                }
                                Err(e) => {
                                    eprintln!("[ERROR] Error sending to {}: {}", client_addr, e);
                                    // Запоминаем проблемного клиента для удаления
                                    clients.remove(&client_addr);
                                    println!("[SERVER] Removed client {}", client_addr);
                                }
                            }
                        }
                    }
                }
            }
            Err(e) => {
                if e.kind() == std::io::ErrorKind::WouldBlock {
                    // Нет данных - нормальная ситуация
                } else {
                    eprintln!("[ERROR] Receive error: {}", e);
                }
            }
        }
        
        // Очистка неактивных клиентов
        let mut to_remove = Vec::new();
        for (addr, client_info) in &clients {
            if client_info.last_seen.elapsed() > CLIENT_TIMEOUT {
                println!("[SERVER] Client timed out: {}", addr);
                to_remove.push(*addr);
            }
        }
        
        for addr in to_remove {
            clients.remove(&addr);
        }
        
        // Пауза для уменьшения нагрузки на CPU
        thread::sleep(Duration::from_millis(1));
    }
}