import socket
import threading
import sys
import os


# create a lock to ensure only one client/server + one thread accessing at a time
lock = threading.Lock()


def main():
    # declare globals
    global port, count
    count = 0

    # stores all our active connecetions
    global active_connections, file_transfer_in_progress
    active_connections = {}
    file_transfer_in_progress = {}

    # check for port input
    if len(sys.argv) != 2:
        print("Usage: python3 chat.py <port no.>")
        sys.exit(1)

    # checks for port to be in a valid range
    try:
        listen_port = int(sys.argv[1])
        if not (1 <= listen_port <= 65535):
            raise ValueError
    except ValueError:
        print("Error: <port no.> must be an integer in range 1-65535.")
        sys.exit(1)

    # read port from the input
    port = int(sys.argv[1])
    print(f"Starting Chat on Port {port}")

    # check if port is available
    test_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        test_socket.bind(("", port))
        test_socket.close()
    except OSError as e:
        print(f"Error: Could not bind to port {port}.\nCause: {e}")
        sys.exit(1)

    # start server --> it is eligible to accept connections now
    thread = threading.Thread(target=handle_connections, daemon=True)
    thread.start()

    # command loop to read user requests
    while True:
        try:
            user_input = input("> ").strip()
            
            if not user_input:
                continue
            
            # split user input into parts
            parts = user_input.split(maxsplit=2)
            command = parts[0].lower()
            
            # check command user entered
            if command == "help":
                help()
            elif command == "myip":
                print(f"My IP: {get_ip()}")
            elif command == "myport":
                print(f"My Port: {get_port()}")
            elif command == "connect":
                connect(parts[1], parts[2])
            elif command == "list":
                list_connections()  # Renamed to avoid conflict with built-in list()
            elif command == "terminate":
                terminate(parts[1])
            elif command == "send":
                send(parts[1], parts[2])
            elif command == "sendfile":
                sendfile(parts[1], parts[2])
            elif command == "exit":
                exit_program()
                break
            else:
                print(f"Unknown command: {command}")
                
        except Exception as e:
            print(f"Error: {e}")



def handle_connections():
    global count, active_connections, port

    # server side - create a connection/socket and listen on it
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

    # check if we are able to bind to the port
    try:
        s.bind(("", port))
    except OSError as e:
        print(f"Error: Could not bind to port {port}: {e}")
        sys.exit(1)
        return
    
    s.listen(10)

    while True:
        # create communication socket after TCP handshake with client (address captured)
        connection_socket, address = s.accept()

        # need to get port used by client (and sent from client) to ensure no duplicated
        # we need this since connection could be from a diff computer (so active_connections dict is not shared)
        data = connection_socket.recv(1024).decode()
        
    
        local_port = int(data)

        print(f"Got connection from {address[0]}:{local_port}")

        # accessing shared structure for both client and server so need mutex
        with lock:
            duplicate_detected = False

            # check if connection already exists to avoid duplicate connections
            for id, connection_info in active_connections.items():
                if connection_info['ip'] == address[0] and connection_info['port'] == local_port: # using address[0] here to get ip
                    print(f"Duplicate detected with connection {id} ({address}:{local_port})")
                    duplicate_detected = True

                    # send duplicate message to client so they can also terminate connection
                    connection_socket.send("CONNECTION_ALREADY_EXISTS".encode())
                    connection_socket.close()
                    break

            if not duplicate_detected:
                # send valid connection message so client can also add to active connections
                connection_socket.send("VALID_CONNECTION".encode())
                # add connection to valid connection dict
                active_connections[count] = {"conn_socket": connection_socket,
                                            "ip": address[0],
                                            "port": local_port}
                count += 1 # update count id
                

                # now need to open a thread to accept messages
                thread = threading.Thread(target = handle_messages, args = (count - 1, connection_socket, address[0], local_port), daemon = True)
                thread.start()

    # close server socket
    s.close()

def handle_messages(count, connection_socket, ip, port):
    global file_transfer_in_progress
    while True:
        # receive the message
        try:
            data = connection_socket.recv(1024).decode(errors='ignore')
            if not data:  # Connection closed
                break
        except Exception as e:
            print(f"\nConnection error with {ip}:{port}: {e}\n> ", end='')
            break
            
        # need to check if the data being sent is a file
        if "FILE_transmit" in data:
            print(f"Receiving file from {ip}:{port}...")
            
            # extract the metadata of the file being received
            try:
                parts = data.split(":", 2)
                if len(parts) != 3:
                    print(f"Invalid file transfer format\n> ", end='')
                    continue
                    
                command, filename, filesize = parts
                filesize = int(filesize)
            except (ValueError, IndexError) as e:
                print(f"Error parsing file transfer metadata: {e}\n> ", end='')
                continue

            # send an ack message to allow the sender to send the file contents
            connection_socket.send("VALID_FILE_CONNECTION".encode())

            try:
                # create the new file name (extract just the filename, not path)
                new_filename = os.path.basename(filename)

                # keep a running storage of the total file, and append all new data to it
                total_file = b''
                while len(total_file) < filesize:
                    remaining = filesize - len(total_file)
                    chunk_size = min(4096, remaining)
                    chunk = connection_socket.recv(chunk_size)
                    
                    if not chunk:  # Connection closed
                        print(f"Connection closed during file transfer\n> ", end='')
                        return
                    
                    total_file += chunk
                
                # open the new file and write total_file to it
                with open(new_filename, "wb") as f:
                    f.write(total_file)
                print(f"Successfully received file: {new_filename}\n> ", end='')
                
            except Exception as e:
                print(f"Cannot create the file {new_filename}: {e}\n> ", end='')
            continue
            
        # if client sends terminate message, close the connection
        elif data == "terminate":
            print(f"\nConnection terminated by {ip}:{port}\n> ", end='')
            connection_socket.close()
            # delete connection from dict of active connections
            with lock:
                del active_connections[count]
            return
        else:
            message_text = (
                f"\n---------------------------------------------\n"
                f"Message received from {ip}:{port}\n"
                f"Message: {data}\n"
                f"---------------------------------------------\n> "
            )
            print(message_text, end='')
    
    

def help():
    # print the help command text for users to see available options
    help_text = (
        "Available commands:\n"
        "1. help\n"
        "2. myip\n"
        "3. myport\n"
        "4. connect <destination> <port no>\n"
        "5. list\n"
        "6. terminate <connection id>\n"
        "7. send <connection id> <message>\n"
        "8. sendfile <connection_id> <filename>\n"
        "9. exit\b"
    )
    print(help_text)

def get_ip():
    # create a UDP socket for quick, limited-overhead connection to google DNS
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    # connect to google ip
    s.connect(("8.8.8.8", 80))
    # extract the ip address
    ip = s.getsockname()[0]
    s.close()
    return ip

def get_port():
    # return the global port passed in on user input
    global count, active_connections, port
    return port

def connect(destination_ip, dest_port):
    global count, active_connections, port
  
    dest_port = int(dest_port)

    # ensure we are not connecting to ourselves
    if (destination_ip == get_ip() and str(dest_port) == str(port)):
        print("You cannot connect to yourself")
        return
    
    # check for duplicates to ensure we are not creating duplicate connections
    with lock: # accessing shared structure for both client and server so need mutex
        for id, connection_info in active_connections.items():
            # if a duplicate is detected, do not initiate the connection/create socket
            if connection_info['ip'] == destination_ip and connection_info['port'] == dest_port:
                print(f"Duplicate detected with connection {id} ({destination_ip}:{dest_port})")
                return
    
    # if no duplicates, create the socket
    connection_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    connection_socket.connect((destination_ip, dest_port))

    # send port so server can validate that this is not a duplicate connection 
    connection_socket.send(str(port).encode())

    # get server's approval for connection
    reply = connection_socket.recv(1024).decode()

    # if duplicate connection, close it
    if reply == "CONNECTION_ALREADY_EXISTS":
        print(f"Connection already exists")
        connection_socket.close()
        return
    else:
        print(f"Connection successful to {destination_ip}:{dest_port}")
        # if successful connection, send success message to server
        with lock:
            connection_socket.send("VALID_CONNECTION".encode())
            # add connection information to active connections dict
            active_connections[count] = {"conn_socket": connection_socket,
                                        "ip": destination_ip,
                                        "port": dest_port}
            count += 1

            # now need to open a thread to accept messages
            thread = threading.Thread(target = handle_messages, args = (count - 1, connection_socket, destination_ip, dest_port), daemon = True)
            thread.start()

def list_connections():
    global count, active_connections, port
    # with resource protection lock, iterate through this instance's active connections and print details
    with lock:
        print("id\tIP address\t\t\tPort No.")
        for id, connection_info in active_connections.items():
            print(f"{id}\t{connection_info['ip']}\t\t\t{connection_info['port']}")

def terminate(conn_id):
    global count, active_connections, port
    conn_id = int(conn_id)

    with lock:
        # check for valid connection
        if conn_id not in active_connections:
            print(f"Invalid Connection ID")
            return
        else:
            # send termination message on desired connection socket's socket (so other end can also terminate), and close connection
            socket = active_connections[int(conn_id)]
            socket['conn_socket'].send("terminate".encode())
            socket['conn_socket'].close()
            print(f"Terminated connection with {conn_id} ({active_connections[conn_id]['ip']}:{active_connections[conn_id]['port']})")
            # remove instance
            del active_connections[conn_id]
            return

def send(conn_id, message):
    global count, active_connections, port
    conn_id = int(conn_id)

    with lock:
        if conn_id not in active_connections:
            print(f"Invalid Connection ID")
            return
        else:
            # extract connection_id's connection, and send message through it
            socket = active_connections[int(conn_id)]
            socket['conn_socket'].send(message.encode())
            print(f"Sent message to Connection {conn_id} ({active_connections[conn_id]['ip']}:{active_connections[conn_id]['port']})")


def sendfile(conn_id, filename):
    global count, active_connections, port
    conn_id = int(conn_id)

    # check if the receiving client is a valid connection
    with lock:
        if conn_id not in active_connections:
            print(f"Invalid Connection ID\n> ", end='')
            return

        # extract connection_id's connection, and send message through it
        socket = active_connections[int(conn_id)]['conn_socket']
    
    try:
        # check if the file is valid before sending it
        if not os.path.exists(filename):
            print(f"Not a valid file\n> ", end='')
            return
            
        # extract the file size
        filesize = os.path.getsize(filename)
        
        if filesize == 0:
            print(f"Not a valid file\n> ", end='')
            return
        
        # send the initial connection message, so client knows to expect a file
        socket.send(f"FILE_transmit:{filename}:{filesize}".encode())

        # open the file as binary so even images transmit safely
        with open(filename, "rb") as f:
            while (1):
                bytes_read = f.read(4096)
                if not bytes_read:
                    break
                socket.sendall(bytes_read)
        print(f"Sent file to Connection {conn_id} ({active_connections[conn_id]['ip']}:{active_connections[conn_id]['port']})")
    except Exception as e:
        print(f"Not a valid file")
        return
    finally:
        # storage block to say file transfer is finished
        file_transfer_in_progress[conn_id] = False
            



def exit_program():
    global count, active_connections, port

    # iterate through all active connections and send termination message (so other end can terminate too), and close connection
    with lock:
        for id, connection_info in active_connections.items():
            # duplicated detected
            connection_socket = active_connections[id]
            connection_socket['conn_socket'].send("terminate".encode())
            connection_socket['conn_socket'].close()
 
    # reset active_connections since all connections are closed
    active_connections = {}
    print(f"\nAll Connections Terminated")


if __name__ == "__main__":
    try:
        main()
    # handle keyboard errors/system exceptions
    except KeyboardInterrupt:
        exit_program()
        sys.exit(0)
    except Exception as e:
        print(f"Error: {e}")
        exit_program()
        sys.exit(1)