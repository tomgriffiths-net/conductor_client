# conductor_client
This is a package for PHP-CLI that connects to conductor server and completes the given jobs.

It talks to conductor_server (2.0.0 or newer) through communicator2, with this PC's communicator2 key unless one is saved for that server. Jobs with a target are given to the PC whose communicator2 name it is.

# commands
Each command starts with conductor_client or cc.
- **connect [ip] [port]**: Connects to the communicator2_server running conductor_server to request jobs and run them, port is optional with default of 8090.
- **password [ip] [port]**: Saves the communicator2 password of that PC, for when it isn't the same as this PC's. Only a key worked out from it is saved (in the serverKeys setting), and an empty password goes back to using this PC's own.
