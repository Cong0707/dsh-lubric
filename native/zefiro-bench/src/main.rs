use std::env;
use std::fs;
use std::time::Instant;

use zefiro::Decoder;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        eprintln!("用法: zefiro-bench <file.zst> [--threads N] [--repeat N]");
        std::process::exit(2);
    }
    let path = &args[1];
    let mut threads = 0usize;
    let mut repeat = 1usize;
    let mut i = 2;
    while i < args.len() {
        match args[i].as_str() {
            "--threads" => { threads = args[i + 1].parse()?; i += 2; }
            "--repeat" => { repeat = args[i + 1].parse()?; i += 2; }
            _ => { i += 1; }
        }
    }

    let t = Instant::now();
    let compressed = fs::read(path)?;
    let read_ms = t.elapsed().as_secs_f64() * 1000.0;
    println!("文件 {} 字节 ({:.1} MB), 读盘 {:.0} ms ({:.0} MB/s)",
        compressed.len(), compressed.len() as f64 / 1e6, read_ms,
        compressed.len() as f64 / 1e6 / (read_ms / 1000.0));

    let mut best = f64::MAX;
    let mut out_len = 0usize;
    for _ in 0..repeat {
        let mut decoder = Decoder::new();
        decoder.set_threads(threads);
        let mut output: Vec<u8> = Vec::new();
        let t = Instant::now();
        decoder.decompress_into_vec(&compressed, &mut output)?;
        let ms = t.elapsed().as_secs_f64() * 1000.0;
        out_len = output.len();
        if ms < best { best = ms; }
    }
    println!("解压后 {} 字节 ({:.1} MB)", out_len, out_len as f64 / 1e6);
    println!("解压 {:.0} ms  -> {:.0} MB/s  (threads={})",
        best, out_len as f64 / 1e6 / (best / 1000.0), if threads == 0 { 0 } else { threads });
    Ok(())
}
