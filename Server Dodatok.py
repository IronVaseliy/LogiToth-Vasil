import socket
import threading

HOST = "0.0.0.0"
PORT = 8080
BUFFER_SIZE = 8192
MAX_MESSAGE_SIZE = 16 * 1024 * 1024

clients = []
avatars = {}       # username -> base64 avatar
usernames = {}     # socket -> username

clients_lock = threading.Lock()
send_locks = {}


def send_to_client(client, data):
    """Безпечно надсилає дані одному клієнту."""
    with clients_lock:
        lock = send_locks.get(client)

    if lock is None:
        return False

    try:
        with lock:
            client.sendall(data)
        return True
    except OSError:
        return False


def broadcast(data, exclude_socket=None):
    """Розсилає повідомлення всім підключеним клієнтам."""
    with clients_lock:
        recipients = [
            client for client in clients
            if client != exclude_socket
        ]

    for client in recipients:
        if not send_to_client(client, data):
            print("Помилка надсилання клієнту")


def handle_client(client_socket):
    username = None
    buffer = bytearray()

    try:
        # Надсилаємо новому клієнту аватарки інших користувачів
        with clients_lock:
            existing_avatars = list(avatars.items())

        for name, avatar in existing_avatars:
            message = f"AVATAR_UPDATE@{name}@{avatar}\n"
            if not send_to_client(client_socket, message.encode("utf-8")):
                return

        while True:
            chunk = client_socket.recv(BUFFER_SIZE)

            if not chunk:
                break

            buffer.extend(chunk)

            if len(buffer) > MAX_MESSAGE_SIZE and b"\n" not in buffer:
                print("Повідомлення перевищує допустимий розмір")
                break

            while b"\n" in buffer:
                line, _, remainder = buffer.partition(b"\n")
                buffer = bytearray(remainder)

                line = line.rstrip(b"\r")

                if not line:
                    continue

                if len(line) > MAX_MESSAGE_SIZE:
                    print("Повідомлення перевищує допустимий розмір")
                    continue

                process_message(client_socket, line)

    except ConnectionResetError:
        print("Клієнт несподівано відключився")

    except OSError as error:
        print(f"Помилка з'єднання: {error}")

    finally:
        disconnect_client(client_socket)


def process_message(client_socket, data):
    """Обробляє отримане повідомлення."""
    try:
        message = data.decode("utf-8")
    except UnicodeDecodeError:
        return

    if message.startswith("AVATAR@"):
        parts = message.split("@", 2)

        if len(parts) != 3:
            return

        username = parts[1]
        avatar = parts[2]

        if not username or not avatar:
            return

        with clients_lock:
            avatars[username] = avatar
            usernames[client_socket] = username

        print(f"Оновлено аватарку: {username}")

        broadcast(
            f"AVATAR_UPDATE@{username}@{avatar}\n".encode("utf-8")
        )

        return

    if message.startswith("TEXT@"):
        parts = message.split("@", 2)

        if len(parts) >= 2:
            username = parts[1]

            with clients_lock:
                usernames[client_socket] = username

    # Розсилаємо TEXT та IMAGE іншим клієнтам
    broadcast(data + b"\n", exclude_socket=client_socket)


def disconnect_client(client_socket):
    """Видаляє клієнта після відключення."""
    with clients_lock:
        if client_socket not in clients:
            return

        clients.remove(client_socket)

        username = usernames.pop(client_socket, None)
        send_locks.pop(client_socket, None)

    try:
        client_socket.close()
    except OSError:
        pass

    print(f"Клієнт відключився: {username or 'невідомий'}")


def main():
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

    server_socket.setsockopt(
        socket.SOL_SOCKET,
        socket.SO_REUSEADDR,
        1
    )

    server_socket.bind((HOST, PORT))
    server_socket.listen(10)

    print(f"Сервер запущено на {HOST}:{PORT}")

    try:
        while True:
            client_socket, address = server_socket.accept()

            with clients_lock:
                clients.append(client_socket)
                send_locks[client_socket] = threading.Lock()

            print(f"Підключився клієнт: {address}")

            thread = threading.Thread(
                target=handle_client,
                args=(client_socket,),
                daemon=True
            )

            thread.start()

    except KeyboardInterrupt:
        print("\nЗавершення роботи сервера...")

    finally:
        with clients_lock:
            connected_clients = list(clients)

        for client in connected_clients:
            disconnect_client(client)

        server_socket.close()


if __name__ == "__main__":
    main()


