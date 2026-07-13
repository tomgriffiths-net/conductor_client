# conductor_client
This is a package for PHP-CLI that connects to conductor server and completes the given jobs.

# commands
Each command starts with conductor_client or cc.
- **connect [ip] [port]**: Connects to a communicator server to request jobs from conductor_server and run the jobs, port is optional with default of 8080.