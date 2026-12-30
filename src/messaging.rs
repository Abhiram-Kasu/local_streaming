use std::ops::Not;

use anyhow::{Context, bail};
use tokio::io::AsyncReadExt;




enum ClientMessages { 
    Search {
        query: String
    },
    Directory,
    Request {
        file_name: String,
        initial_chunk_size: usize
    },
    Cancel,
    Pause { 
        timeout: std::time::Instant
    },
    Continue {
        seq_number: usize
    }
}

struct FileItem {

    name: String,
    // in bytes
    size: usize
 }
enum ServerMessage<'a> {
    Data { 
        data: &'a [u8],
        // so that we can keep track of when the client pauses and continues the streaming of the data
        seq_number: usize   
    },
    // If the client requests a pause for too long, we just use a set MAX time timeout and if we still get no continue message, then we cancel the entire stream
    Timeout,
}


pub struct Message { 
    size: usize, 
    data: Vec<u8>
}
// Message format is <size to read><data>
pub async fn parse_message(raw_stream: &mut tokio::net::TcpStream) -> anyhow::Result<Message> { 
    // read the first 8 bytes to see how much to allocate
    let mut local_size_buffer = [0u8; 8];
    raw_stream.read_exact(&mut local_size_buffer).await?;
    let data_size = u64::from_ne_bytes(local_size_buffer);

    const MAX_BUFFER_SIZE: u64 = 1024*1024;

    if data_size > MAX_BUFFER_SIZE { 
        bail!("Requested size of data buffer too large")
    }
    
    let mut data_buffer = Vec::with_capacity(data_size as usize);

    match raw_stream.read_exact(&mut data_buffer).await? { 
        x if x == data_size as usize => {
            Ok(Message { 
                size: data_size as usize,
                data: data_buffer
            })
        }
        x => { 
            bail!("Only read {x} bytes from stream, invalid format")
        }
    }
}