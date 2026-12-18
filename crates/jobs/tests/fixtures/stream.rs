use std::io::{self, BufRead};
fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("map") => for line in io::stdin().lock().lines() {
            for word in line.unwrap().split_whitespace() { println!("{word}\t1"); }
        },
        Some("reduce") => {
            let mut last = String::new(); let mut count = 0u64;
            for line in io::stdin().lock().lines() {
                let line = line.unwrap(); let (key, value) = line.split_once('\t').unwrap();
                if count > 0 && last != key { println!("{last}\t{count}"); count = 0; }
                last = key.to_owned(); count += value.parse::<u64>().unwrap();
            }
            if count > 0 { println!("{last}\t{count}"); }
        },
        Some("sleep") => std::thread::sleep(std::time::Duration::from_secs(30)),
        Some("flood") => for _ in 0..20_000 { println!("a long line that exceeds a tiny output quota"); },
        _ => { eprintln!("intentional fixture failure"); std::process::exit(9); }
    }
}
