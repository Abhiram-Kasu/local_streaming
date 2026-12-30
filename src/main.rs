mod messaging;
use std::sync::atomic::AtomicUsize;

use anyhow::Context;
use tokio::net::{TcpListener, TcpStream};
#[derive(Debug)]
struct ConnectionCtx { 
    stream: TcpStream,
    id: usize
}



#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let listener = TcpListener::bind("localhost:8001")
        .await
        .context("Failed to open TCP listener")?;

    let id_gen = AtomicUsize::new(0);

    loop {
        let (stream, address) = listener.accept().await?;
        let curr_stream_id = id_gen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let curr_ctx = ConnectionCtx { 
            id: curr_stream_id,
            stream: stream
        };
        println!("Received Connection for {address} with id:");
        
        // spawn a tokio task for each stream
        tokio::spawn(async move { 
            
            match handle_stream(curr_ctx).await { 
                Ok (()) => println!("Handled stream {curr_stream_id} succesfully"),
                Err(err) => eprintln!("Stream {curr_stream_id} errored with: {err}")
            }
        });
    }

    Ok(())
}

async fn handle_stream(ctx: ConnectionCtx) -> anyhow::Result<()> {
    Ok(())
}
