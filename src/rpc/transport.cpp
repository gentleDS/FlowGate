#include "rpc/transport.h"

#include <muduo/net/EventLoop.h>
#include <openssl/err.h>
#include <openssl/x509v3.h>

#include <cstdlib>

namespace flowgate::rpc {
namespace {
constexpr std::size_t kMaxBuffered = 256 * 1024;
constexpr double kHandshakeSeconds = 3.0;

bool fail(const Transport::Connection &conn) {
    conn->forceClose();
    return false;
}
} // namespace

bool loadTls(TlsContext &context, bool required) {
    const auto *ca = std::getenv("FG_RPC_CA_FILE");
    const auto *cert = std::getenv("FG_RPC_CERT_FILE");
    const auto *key = std::getenv("FG_RPC_KEY_FILE");
    if (!ca && !cert && !key)
        return !required;
    if (!ca || !cert || !key)
        return false;

    TlsContext candidate(SSL_CTX_new(TLS_method()), SSL_CTX_free);
    auto *ctx = candidate.get();
    if (!ctx)
        return false;
    // 禁止服务进程等待交互式密码。密钥文件权限由挂载方控制。
    SSL_CTX_set_default_passwd_cb(ctx, [](char *, int, int, void *) { return 0; });
    SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, nullptr);
    SSL_CTX_set_session_cache_mode(ctx, SSL_SESS_CACHE_OFF);
    if (!SSL_CTX_set_min_proto_version(ctx, TLS1_3_VERSION) || !SSL_CTX_set_num_tickets(ctx, 0) ||
        !SSL_CTX_load_verify_locations(ctx, ca, nullptr) ||
        !SSL_CTX_use_certificate_chain_file(ctx, cert) ||
        !SSL_CTX_use_PrivateKey_file(ctx, key, SSL_FILETYPE_PEM) || !SSL_CTX_check_private_key(ctx))
        return false;
    context = std::move(candidate);
    return true;
}

Transport *Transport::get(const Connection &conn) {
    auto *state = boost::any_cast<std::shared_ptr<Transport>>(conn->getMutableContext());
    return state ? state->get() : nullptr;
}

bool Transport::open(const Connection &conn, const TlsContext &context, bool server) {
    auto state = std::make_shared<Transport>();
    if (context) {
        state->ssl_.reset(SSL_new(context.get()));
        SSL *ssl = state->ssl_.get();
        if (!ssl || X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(ssl),
                                                  conn->peerAddress().toIp().c_str()) != 1)
            return fail(conn);
        // 内存 BIO 将 OpenSSL 与 Muduo 的非阻塞读写解耦。SSL 接管两个 BIO。
        SSL_set0_rbio(ssl, BIO_new(BIO_s_mem()));
        SSL_set0_wbio(ssl, BIO_new(BIO_s_mem()));
        if (!SSL_get_rbio(ssl) || !SSL_get_wbio(ssl))
            return fail(conn);
        if (server)
            SSL_set_accept_state(ssl);
        else
            SSL_set_connect_state(ssl);
        if (!state->handshake(conn))
            return false;
        conn->getLoop()->runAfter(kHandshakeSeconds, [weak = std::weak_ptr(conn)] {
            if (auto client = weak.lock(); client && client->connected()) {
                auto *channel = Transport::get(client);
                if (!channel || !channel->ready())
                    client->forceClose();
            }
        });
    }
    conn->setContext(state);
    return true;
}

bool Transport::ready() const {
    return !ssl_ || SSL_is_init_finished(ssl_.get());
}

bool Transport::flush(const Connection &conn) {
    auto *out = SSL_get_wbio(ssl_.get());
    char buffer[16384];
    while (BIO_ctrl_pending(out)) {
        const int n = BIO_read(out, buffer, sizeof(buffer));
        if (n <= 0 || conn->outputBuffer()->readableBytes() + n > kMaxBuffered)
            return fail(conn);
        conn->send(buffer, n);
    }
    return true;
}

bool Transport::handshake(const Connection &conn) {
    ERR_clear_error();
    const int rc = SSL_do_handshake(ssl_.get());
    if (rc != 1 && SSL_get_error(ssl_.get(), rc) != SSL_ERROR_WANT_READ)
        return fail(conn);
    return flush(conn);
}

muduo::net::Buffer *Transport::receive(const Connection &conn, muduo::net::Buffer *wire) {
    if (!ssl_)
        return wire;
    auto *in = SSL_get_rbio(ssl_.get());
    const auto n = wire->readableBytes();
    if (BIO_ctrl_pending(in) + n > kMaxBuffered ||
        BIO_write(in, wire->peek(), static_cast<int>(n)) != static_cast<int>(n)) {
        fail(conn);
        return nullptr;
    }
    wire->retrieveAll();
    if (!ready() && (!handshake(conn) || !ready()))
        return nullptr;
    // TLS 记录和 RPC 帧边界彼此独立。半帧留到下一次可读回调。
    char block[16384];
    for (;;) {
        ERR_clear_error();
        int count = SSL_read(ssl_.get(), block, sizeof(block));
        if (count <= 0) {
            if (SSL_get_error(ssl_.get(), count) != SSL_ERROR_WANT_READ) {
                fail(conn);
                return nullptr;
            }
            break;
        }
        if (plain_.readableBytes() + count > kMaxBuffered) {
            fail(conn);
            return nullptr;
        }
        plain_.append(block, count);
    }
    return flush(conn) ? &plain_ : nullptr;
}

bool Transport::send(const Connection &conn, const std::string &data) {
    if (!ready() || !conn->connected())
        return false;
    if (!ssl_) {
        if (conn->outputBuffer()->readableBytes() + data.size() > kMaxBuffered)
            return fail(conn);
        conn->send(data);
        return true;
    }
    ERR_clear_error();
    if (SSL_write(ssl_.get(), data.data(), static_cast<int>(data.size())) !=
        static_cast<int>(data.size()))
        return fail(conn);
    return flush(conn);
}
} // namespace flowgate::rpc
