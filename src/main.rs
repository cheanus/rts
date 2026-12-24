use clap::Parser;
use rts::cli;
use rts::cli::RtsClient;
use rts::server;

#[tokio::main]
async fn main() {
    let args = cli::args::Args::parse();

    let command = match args.command {
        Some(cmd) => cmd,
        None => {
            if cli::is_server_alive().await {
                cli::args::Commands::List
            } else {
                cli::args::Commands::Server
            }
        }
    };

    match command {
        cli::args::Commands::Server => {
            server::server(cli::get_server_host()).await;
        }
        cli::args::Commands::Run {
            label,
            path,
            mode,
            command,
            gpu,
            gpu_mem,
        } => {
            let client = RtsClient::new();
            client
                .push_task(label, path, mode, command.join(" "), gpu, gpu_mem)
                .await
                .unwrap_or_else(|e| eprintln!("Cannot push task: {}", e))
        }
        cli::args::Commands::Edit {
            ids,
            gpu,
            memory_gib,
            label,
        } => {
            let req = server::scheme::EditRequest {
                ids,
                gpu,
                memory_gib,
                label,
            };
            if let Err(e) = RtsClient::new().edit(&req).await {
                eprintln!("Edit failed: {e}");
                std::process::exit(1);
            }
            println!("Updated tasks: {:?}", req.ids);
        }
        cli::args::Commands::List => {
            let client = RtsClient::new();
            client
                .list_tasks()
                .await
                .unwrap_or_else(|e| eprintln!("Cannot list tasks: {}", e))
        }
        cli::args::Commands::Do { mode } => {
            let client = RtsClient::new();
            cli::handle_do_command(&mode, &client)
                .await
                .unwrap_or_else(|e| eprintln!("Command failed: {}", e))
        }
        cli::args::Commands::Config {
            num_slots,
            gpu_ids,
            gpu_threshold,
        } => {
            let client = RtsClient::new();
            client
                .configure(num_slots, gpu_ids, gpu_threshold)
                .await
                .unwrap_or_else(|e| eprintln!("Cannot configure: {}", e))
        }
    }
}
