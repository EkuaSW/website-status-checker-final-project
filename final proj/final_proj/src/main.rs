use std::fs;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;
use reqwest::blocking::Client;
use chrono::Local;
use num_cpus;

fn main() {
    // default configuration
    let workers = num_cpus::get(); // Use number of logical CPU cores
    let timeout_secs = 10; // Default timeout
    let retries = 3; // Default number of retries

    // file to read URLs from
    let file_path = "sites.txt";

    // reading URLs from the file
    let contents = fs::read_to_string(file_path).unwrap_or_else(|err| {
        eprintln!("Error reading file {}: {}", file_path, err);
        std::process::exit(2);
    });

    let mut urls: Vec<String> = Vec::new();
    for line in contents.lines() {
        let line = line.trim();
        if !line.is_empty() && !line.starts_with('#') {
            urls.push(line.to_string());
        }
    }

    if urls.is_empty() {
        eprintln!("No URLs found in {}.", file_path);
        std::process::exit(1);
    }

    // shared client
    let client = Client::builder()
        .timeout(Duration::from_secs(timeout_secs))
        .build()
        .expect("Failed to build HTTP client");

    let (tx, rx) = mpsc::channel();
    let urls = Arc::new(Mutex::new(urls));
    let client = Arc::new(client);

    for _ in 0..workers {
        let tx = tx.clone();
        let urls = Arc::clone(&urls);
        let client = Arc::clone(&client);

        thread::spawn(move || {
            loop {
                let url = {
                    let mut urls = urls.lock().unwrap();
                    if urls.is_empty() {
                        break;
                    }
                    urls.pop()
                };

                if let Some(url) = url {
                    let mut attempts = 0;
                    let success = loop {
                        attempts += 1;
                        let res = client.get(&url).send();
                        match res {
                            Ok(resp) if resp.status().is_success() => break true,
                            Ok(resp) => {
                                eprintln!("{} failed with status: {}", url, resp.status());
                                if attempts >= retries {
                                    break false;
                                }
                            }
                            Err(e) => {
                                eprintln!("Error fetching {}: {}", url, e);
                                if attempts >= retries {
                                    break false;
                                }
                            }
                        }
                        thread::sleep(Duration::from_secs(1));
                    };

                    let timestamp = Local::now().to_rfc3339();
                    tx.send((url, success, timestamp)).unwrap();
                } else {
                    break;
                }
            }
        });
    }

    drop(tx); // close the sending side

    println!("Website Status Report:");
    for (url, success, timestamp) in rx {
        println!(
            "[{}] {} - {}",
            timestamp,
            url,
            if success { "UP" } else { "DOWN" }
        );
    }
}
