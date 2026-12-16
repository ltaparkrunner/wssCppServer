# wssCppServer

A lightweight, secure WebSocket (`WSS`) server built in C++ using **Boost.Asio** and **Boost.Beast**.

## Features

* **Secure WebSockets (`WSS`):** Encrypted real-time communication over TLS/SSL via OpenSSL.
* **Asynchronous Networking:** High-concurrency I/O powered by Boost.Asio and Boost.Beast.
* **Data Serialization & Auth:** Built with Protocol Buffers (`protobuf`), JSON (`nlohmann_json`), and JWT authentication (`jwt-cpp`).
* **Storage & Database:** Integrated with MongoDB (`mongocxx`/`bsoncxx`) and S3-compatible object storage (AWS S3 / MinIO).
* **Containerized Setup:** Ready to build and deploy out of the box with Docker Compose.

## Prerequisites

* [Docker](https://docker.com) and [Docker Compose](https://docker.com) (Recommended)
* *Optional (for local builds):* C++ compiler (C++17/20), CMake, Boost, OpenSSL, Protobuf, `nlohmann_json`, `jwt-cpp`, `mongo-cxx-driver`, and AWS SDK for C++.

## Configuration

### 1. Environment Variables

Create a `.env` file in the root directory of the project before starting the server:

```env
# MongoDB connection parameters
MONGO_URL=mongodb://localhost:27017/images_db

# AWS S3 / MinIO settings
S3_ENDPOINT=http://minio:9000
S3_ACCESS_KEY=admin
S3_SECRET_KEY=password123
S3_BUCKET=images

# Security (JWT Tokens)
JWT_SECRET=my_super_secret_jwt_key_2026
```

| Variable | Description | Example / Default |
| :--- | :--- | :--- |
| `MONGO_URL` | MongoDB connection URI and target database | `mongodb://localhost:27017/images_db` |
| `S3_ENDPOINT` | Endpoint URL for MinIO or AWS S3 storage | `http://minio:9000` |
| `S3_ACCESS_KEY` | Access key ID for S3/MinIO authentication | `admin` |
| `S3_SECRET_KEY` | Secret access key for S3/MinIO authentication | `password123` |
| `S3_BUCKET` | Target bucket name for storing images | `images` |
| `JWT_SECRET` | Secret key used to sign and verify JWT tokens | `my_super_secret_jwt_key_2026` |

### 2. SSL/TLS Certificates (`WSS`)

To run the WebSocket server over TLS (`wss://`), generate a self-signed certificate and private key (`cert.pem` and `key.pem`) for local development:

```bash
openssl req -x509 -newkey rsa:4096 -keyout key.pem -out cert.pem -sha256 -days 365 -nodes -subj "/CN=localhost"
```

> **Security Note:** Never commit `.env`, `key.pem`, or `cert.pem` to version control. Ensure they are listed in your `.gitignore`, and replace default secrets with strong credentials in production.

## Quick Start (Docker)

1. **Clone the repository:**
   ```bash
   git clone <your-repository-url>
   cd wssServer
   ```

2. **Set up configuration and certificates:**
   Create your `.env` file and generate `key.pem` / `cert.pem` as shown in the [Configuration](#configuration) section.

3. **Build and start the server:**
   ```bash
   docker compose up --build
   ```

   To run in the background (detached mode):
   ```bash
   docker compose up -d --build
   ```

4. **Stop the server:**
   ```bash
   docker compose down
   ```

## Local Build (Without Docker)

If you prefer to build the project locally on Ubuntu/Debian:

```bash
cmake -S . -B build
cmake --build build -j\$(nproc)
```

## License

This project is licensed under the MIT License. See the `LICENSE` file for details.
