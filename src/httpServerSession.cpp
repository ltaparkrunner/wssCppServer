#include "httpServerSession.hpp" // Include the class header file
#include "auxil.hpp"

HttpServerSession::HttpServerSession(tcp::socket socket, ssl::context& ctx, Database& db, Aws::S3::S3Client& s3, Config& cfg, bool is_auth)
: stream_(init_stream(std::move(socket), ctx, is_auth)),
  db_(db), s3_client_(s3), cfg_(cfg), is_auth_server_(is_auth) {}


void HttpServerSession::start() {
    if (std::holds_alternative<beast::ssl_stream<tcp::socket>>(stream_)) {
        std::get<beast::ssl_stream<tcp::socket>>(stream_).async_handshake(
            ssl::stream_base::server, 
            beast::bind_front_handler(&HttpServerSession::on_handshake, shared_from_this())
        );
    } else {
        do_read();
    }
}

void HttpServerSession::do_read() {
    req_ = {};

    std::visit([this](auto& active_stream) {
        http::async_read(active_stream, buffer_, req_, 
            beast::bind_front_handler(&HttpServerSession::on_read, shared_from_this()));
    }, stream_);
}

void HttpServerSession::on_read(beast::error_code ec, std::size_t) {
    // Check for read errors BEFORE logging (prevents empty lines in the log)
    if (ec == http::error::end_of_stream) {
        std::cerr << "HTTP Connection closed by client." << std::endl;
        return;
    }
    if (ec) { 
        std::cerr << "HTTP Read Error: " << ec.message() << std::endl;
        return;
    }

    // Handle WebSocket upgrade (only on the main port 8080)
    if (!is_auth_server_ && websocket::is_upgrade(req_)) {
        std::string auth_header = std::string(req_[http::field::authorization]);
        if (auth_header.empty() || auth_header.rfind("Bearer ", 0) != 0) {
            send_http_string_response(http::status::unauthorized, "Unauthorized");
            return;
        }
        
        std::string token = auth_header.substr(7);
        try {
            //  1. Decode the token first
            auto decoded = jwt::decode<jwt::traits::nlohmann_json>(token);

            // 2. Create and configure the verifier
            auto verifier = jwt::verify<jwt::traits::nlohmann_json>();
            verifier.allow_algorithm(jwt::algorithm::hs256{ std::string(cfg_.jwt_secret) });
            verifier.with_issuer(std::string("picture_server"));
            verifier.leeway(10); 

            // 3. Call verify(). It takes the decoded token, validates it (exp, iss, signature),
            // and returns void. If validation fails, it throws an exception caught by the catch block.
            verifier.verify(decoded);

            // 4. At this point, the token is guaranteed to be valid. Proceed using the `decoded` object
            nlohmann::json header_obj  = decoded.get_header_json();
            nlohmann::json payload_obj = decoded.get_payload_json();

            std::string user_id = decoded.get_payload_claim("id").as_string();

            // Hand off to the WebSocket session...
            auto& ssl_stream = std::get<beast::ssl_stream<tcp::socket>>(stream_);
            auto wss = std::make_shared<WssSession>(
                std::move(ssl_stream), 
                db_, s3_client_, cfg_, user_id
            );
            
            wss->start(std::move(req_));
            return;
        } catch (const std::exception& e) {
            std::cerr << "JWT Validation Failed: " << e.what() << std::endl;
            send_http_string_response(http::status::unauthorized, "Unauthorized");
            return;
        } catch (...) {
            std::cerr << "Unknown JWT Validation Error" << std::endl;
            send_http_string_response(http::status::unauthorized, "Unauthorized");
            return;
        }
    }

    if (is_auth_server_) {
        handle_rest_api();
    } else {
        send_json_response(http::status::not_found, json{{"error", "Not Found"}});
    }
}

void HttpServerSession::handle_rest_api() {
    std::string content_type = std::string(req_[http::field::content_type]);
    std::string username, password;

    // Emulate Node.js (express.json / urlencoded) — parse parameters from any payload format
    if (content_type.find("application/x-www-form-urlencoded") != std::string::npos) {
        auto fields = parse_form_body(req_.body());
        username = fields["username"];
        password = fields["password"];
    } else {
        try {
            auto body = json::parse(req_.body());
            username = body.value("username", "");
            password = body.value("password", "");
        } catch (...) {
            // Handle invalid JSON payload
        }
    }

    if (req_.method() == http::verb::post && req_.target() == "/auth/register") {
        
        if (username.empty() || password.empty()) {
            send_json_response(http::status::bad_request, json{{"error", "Missing fields"}});
            return;
        }
    
        auto self = shared_from_this();
        
        // Safely extract the executor from std::variant using std::visit
        auto thread_pool_executor = std::visit([](auto& s) { 
            return beast::get_lowest_layer(s).get_executor(); 
        }, stream_);
        
        boost::asio::post(thread_pool_executor, [=, this]() {
            try {
                auto mongo_db = db_.get_db(); 
                auto users_collection = mongo_db["users"];
                auto records_collection = mongo_db["ImageRecord"];
                
                std::string bucket_name = cfg_.s3_bucket;
                std::string users_prefix = "USERS";
    
                auto existing = users_collection.find_one(
                    bsoncxx::builder::stream::document{} << "login" << username << bsoncxx::builder::stream::finalize
                );
                
                if (existing) {
                    // Dispatch the task back to the socket's I/O thread via std::visit
                    auto io_executor = std::visit([](auto& s) { return beast::get_lowest_layer(s).get_executor(); }, stream_);
                    boost::asio::post(io_executor, [this, self]() {
                        send_json_response(http::status::bad_request, json{{"error", "Пользователь уже существует"}});
                    });
                    return;
                }
    
                Aws::S3::Model::HeadBucketRequest head_bucket_req;
                head_bucket_req.SetBucket(bucket_name);
                auto head_bucket_outcome = s3_client_.HeadBucket(head_bucket_req);
    
                if (!head_bucket_outcome.IsSuccess()) {
                    
                    // Header included to resolve the incomplete type error
                    Aws::S3::Model::CreateBucketRequest create_bucket_req;
                    create_bucket_req.SetBucket(bucket_name);
                    
                    auto create_bucket_outcome = s3_client_.CreateBucket(create_bucket_req);
                    if (!create_bucket_outcome.IsSuccess()) {
                        throw std::runtime_error("Failed to create S3 bucket: " + create_bucket_outcome.GetError().GetMessage());
                    }
                }
    
                std::string pass_hash = AuthUtils::hash_password(password);
                auto user_res = users_collection.insert_one(
                    bsoncxx::builder::stream::document{} 
                    << "login" << username 
                    << "password" << pass_hash 
                    << bsoncxx::builder::stream::finalize
                );
                
                if (!user_res) {
                    throw std::runtime_error("Failed to insert user into MongoDB");
                }
                
                std::string uid = user_res->inserted_id().get_oid().value.to_string();
    
                std::string placeholder_path = users_prefix + "/" + uid + "/.placeholder";
                
                Aws::S3::Model::PutObjectRequest put_obj_req;
                put_obj_req.SetBucket(bucket_name);
                put_obj_req.SetKey(placeholder_path);
                
                auto request_stream = std::make_shared<std::stringstream>("");
                put_obj_req.SetBody(request_stream);
    
                auto put_obj_outcome = s3_client_.PutObject(put_obj_req);
                if (!put_obj_outcome.IsSuccess()) {
                    throw std::runtime_error("Failed to upload .placeholder to S3: " + put_obj_outcome.GetError().GetMessage());
                }
    
                using bsoncxx::builder::stream::open_document;
                using bsoncxx::builder::stream::close_document;
                
                auto placeholder_record = bsoncxx::builder::stream::document{}
                    << "name" << ".placeholder"
                    << "originalName" << ".placeholder"
                    << "folder" << (users_prefix + "/" + uid)
                    << "s3Key" << placeholder_path
                    << "bucket" << bucket_name
                    << "userLogin" << username
                    << "size" << 0
                    << "info" << open_document 
                        << "type" << "initialization_file" 
                    << close_document
                    << bsoncxx::builder::stream::finalize;
    
                records_collection.insert_one(placeholder_record.view());
    
                std::string token = AuthUtils::generate_token(uid, cfg_.jwt_secret);
    
                // Dispatch the response back to the socket's I/O thread via std::visit
                auto io_executor = std::visit([](auto& s) { return beast::get_lowest_layer(s).get_executor(); }, stream_);
                boost::asio::post(io_executor, [this, self, token]() {
                    send_json_response(http::status::created, json{
                        {"message", "Пользователь создан"}, 
                        {"token", token}
                    });
                });
    
            } catch (const std::exception& e) {
                std::cerr << "Error during registration algorithm: " << e.what() << std::endl;
                auto io_executor = std::visit([](auto& s) { return beast::get_lowest_layer(s).get_executor(); }, stream_);
                boost::asio::post(io_executor, [this, self]() {
                    send_json_response(http::status::internal_server_error, json{{"error", "Ошибка сервера при регистрации"}});
                });
            } catch (...) {
                auto io_executor = std::visit([](auto& s) { return beast::get_lowest_layer(s).get_executor(); }, stream_);
                boost::asio::post(io_executor, [this, self]() {
                    send_json_response(http::status::internal_server_error, json{{"error", "Ошибка сервера при регистрации"}});
                });
            }
        });
        return;
    }
    else if (req_.method() == http::verb::post && req_.target() == "/auth/login") {
        
        // 1. Fast-fail check for empty fields before offloading to the thread pool
        if (username.empty() || password.empty()) {
            send_json_response(http::status::bad_request, json{{"error", "Missing fields"}});
            return;
        }
    
        // Capture a shared_ptr to the session to keep it alive during background execution
        auto self = shared_from_this();
        
        // Безопасно извлекаем executor через std::visit из std::variant stream_
        auto thread_pool_executor = std::visit([](auto& s) { 
            return beast::get_lowest_layer(s).get_executor(); 
        }, stream_);
        
        // Offload blocking operations (DB query and password hashing) to the thread pool
        boost::asio::post(thread_pool_executor, [=, this]() {
            try {
                auto mongo_db = db_.get_db(); 
                auto users_collection = mongo_db["users"];
    
                // 2. Look up the user in MongoDB by username
                auto user_doc = users_collection.find_one(
                    bsoncxx::builder::stream::document{} << "login" << username << bsoncxx::builder::stream::finalize
                );
                
                if (!user_doc) {
                    // Dispatch the "Invalid username" response back to the socket's I/O thread
                    auto io_executor = std::visit([](auto& s) { return beast::get_lowest_layer(s).get_executor(); }, stream_);
                    boost::asio::post(io_executor, [this, self]() {
                        send_json_response(http::status::unauthorized, json{{"error", "Неверный логин"}});
                    });
                    return;
                }
    
                auto view = user_doc->view();
                std::string stored_hash{ view["password"].get_string().value };
                std::string uid = view["_id"].get_oid().value.to_string();
    
                // 3. Verify passwords.
                // NOTE: If AuthUtils::hash_password embeds a salt inside the hash (e.g., bcrypt),
                // use a dedicated verification function such as AuthUtils::verify_password(password, stored_hash).
                // For plain hashes (SHA256/MD5), the direct comparison below is valid:
                std::string incoming_hash = AuthUtils::hash_password(password);
                
                if (incoming_hash != stored_hash) {
                    auto io_executor = std::visit([](auto& s) { return beast::get_lowest_layer(s).get_executor(); }, stream_);
                    boost::asio::post(io_executor, [this, self]() {
                        send_json_response(http::status::unauthorized, json{{"error", "Неверный пароль"}});
                    });
                    return;
                }
    
                // 4. JWT: Generate access token
                std::string token = AuthUtils::generate_token(uid, cfg_.jwt_secret);
    
                // 5. Send success response to the client
                auto io_executor = std::visit([](auto& s) { return beast::get_lowest_layer(s).get_executor(); }, stream_);
                boost::asio::post(io_executor, [this, self, token]() {
                    send_json_response(http::status::ok, json{{"token", token}});
                });
    
            } catch (const std::exception& e) {
                std::cerr << "Error during login algorithm: " << e.what() << std::endl;
                auto io_executor = std::visit([](auto& s) { return beast::get_lowest_layer(s).get_executor(); }, stream_);
                boost::asio::post(io_executor, [this, self]() {
                    send_json_response(http::status::internal_server_error, json{{"error", "Ошибка входа"}});
                });
            } catch (...) {
                auto io_executor = std::visit([](auto& s) { return beast::get_lowest_layer(s).get_executor(); }, stream_);
                boost::asio::post(io_executor, [this, self]() {
                    send_json_response(http::status::internal_server_error, json{{"error", "Ошибка входа"}});
                });
            }
        });
        return;
    }
    else {
        send_json_response(http::status::not_found, json{{"error", "Not Found"}});
    }           
}

void HttpServerSession::send_json_response(http::status status, const json& body) {
    auto res = std::make_shared<http::response<http::string_body>>(status, req_.version());
    res->set(http::field::content_type, "application/json");
    res->body() = body.dump();
    res->keep_alive(req_.keep_alive()); // Propagate the Keep-Alive state to the client
    res->prepare_payload();

    std::visit([this, res](auto& active_stream) {
        http::async_write(active_stream, *res, [self = shared_from_this(), res](beast::error_code ec, std::size_t) {
            // Keep-Alive handling: queue reading the next request on the same socket
            if (!ec && res->keep_alive()) {
                self->do_read();
            }
        });
    }, stream_);
}

void HttpServerSession::send_http_string_response(http::status status, const std::string& msg) {
    auto res = std::make_shared<http::response<http::string_body>>(status, req_.version());
    res->set(http::field::content_type, "text/plain");
    res->body() = msg;
    res->keep_alive(req_.keep_alive());
    res->prepare_payload();

    std::visit([this, res](auto& active_stream) {
        http::async_write(active_stream, *res, [self = shared_from_this(), res](beast::error_code ec, std::size_t) {
            if (!ec && res->keep_alive()) {
                self->do_read();
            }
        });
    }, stream_);
}