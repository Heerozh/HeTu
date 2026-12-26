// HeTu 协议的压测端，由 benchmark/rpc_ceiling.py 编译、调用。只支持 Linux。
//
// 服务端一次 RPC 只花几微秒，Python 写的客户端每次调用自己要花约 30 微秒，几个进程也压不满一个 worker，所以这里用 C++。协议照
// 完整的来：三层管道（msgpack、zlib 流、ChaCha20-Poly1305）全开，每个回复都验签、解压、核对开头，服务端算错一个字节就退出。
//
// 用法：loadgen 端口 每线程连接数 CPU列表 预热秒 计时秒 负载 [每秒总次数]
// - 每个 CPU 一个线程，线程绑在上面；
// - 不给每秒次数是闭环：每条连接一问一答，压满为止；给了是定速（开环）：按泊松过程排发送时刻，延迟从排定的时刻算起，
//   服务端慢了排队的时间也算进去。
// 输出：BEGIN 开始时刻 结束时刻（CLOCK_MONOTONIC，秒）；RESULT 每秒次数 p50 p99 p99.9（毫秒）
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <sched.h>
#include <sodium.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <zlib.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {

constexpr double kNever = 1e300;
// 三种负载的随机参数都取 1～30000，同 seed_get_rows.py 准备的行
constexpr int kRows = 30000;

double now() { return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count(); }

[[noreturn]] void die(const char* what) {
    std::fprintf(stderr, "loadgen: %s\n", what);
    std::exit(1);
}

struct Options {
    int port, connections;
    std::vector<int> cpus;
    double warmup, seconds;
    std::string workload;
    double rate = 0;  // 每条连接每秒几次，0 是闭环
};

std::atomic<double> begin_at{kNever}, end_at{kNever};
std::atomic<int> ready{0};

// ============ 协议 ============

using Nonce = unsigned char[crypto_aead_chacha20poly1305_IETF_NPUBBYTES];

// 方向占一个字节（客户端发的是 0xff），计数器是大端，从 1 开始
void make_nonce(Nonce& out, unsigned char sign, std::uint64_t count) {
    std::memset(out, 0, sizeof out);
    out[0] = sign;
    for (std::size_t i = 0; i < 8; i++) out[sizeof out - 1 - i] = static_cast<unsigned char>(count >> (8 * i));
}

void pack_str(std::string& out, std::string_view s) {
    out += static_cast<char>(0xa0 | s.size());
    out += s;
}

void pack_uint32(std::string& out, std::uint32_t v) {
    out += static_cast<char>(0xce);
    for (int shift = 24; shift >= 0; shift -= 8) out += static_cast<char>(v >> shift);
}

void pack_bin(std::string& out, std::string_view s) {
    out += static_cast<char>(0xc4);
    out += static_cast<char>(s.size());
    out += s;
}

class Connection {
public:
    Connection(const Options& options, std::uint64_t seed) : options_(options), random_(seed) { open(); }
    Connection(const Connection&) = delete;
    Connection& operator=(const Connection&) = delete;
    ~Connection() {
        close(fd_);
        deflateEnd(&deflate_);
        inflateEnd(&inflate_);
    }

    int fd() const { return fd_; }

    // 发一次调用。since：延迟从什么时候算起
    void call(double since) {
        std::string message;
        message += static_cast<char>(options_.workload == "hello_world" ? 0x92 : 0x93);
        pack_str(message, "rpc");
        pack_str(message, options_.workload);
        if (options_.workload != "hello_world") pack_uint32(message, 1 + static_cast<std::uint32_t>(random_() % kRows));

        unsigned char zipped[1024], sealed[1100];
        deflate_.next_in = reinterpret_cast<Bytef*>(message.data());
        deflate_.avail_in = static_cast<uInt>(message.size());
        deflate_.next_out = zipped;
        deflate_.avail_out = sizeof zipped;
        if (deflate(&deflate_, Z_SYNC_FLUSH) != Z_OK) die("deflate");
        Nonce nonce;
        make_nonce(nonce, 0xff, ++sent_);
        unsigned long long size;
        crypto_aead_chacha20poly1305_ietf_encrypt(sealed, &size, zipped, sizeof zipped - deflate_.avail_out, nullptr, 0, nullptr, nonce, key_);
        waiting_.push_back(since);
        send_frame(sealed, size);
    }

    // 收到了数据：每个回复调一次 on_reply(它那次调用的 since)
    template <class F>
    void receive(F on_reply) {
        read_more();
        const unsigned char* data;
        std::size_t size;
        while (next_frame(data, size)) {
            check_reply(open_reply(data, size));
            if (waiting_.empty()) die("reply without a request");
            const double since = waiting_.front();
            waiting_.pop_front();
            on_reply(since);
        }
    }

    // 定速时下一次该发的时刻
    double next_at = 0;
    void schedule() { next_at += std::exponential_distribution<double>(options_.rate)(random_); }

private:
    void open() {
        fd_ = socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(static_cast<std::uint16_t>(options_.port));
        inet_pton(AF_INET, "127.0.0.1", &address.sin_addr);
        if (connect(fd_, reinterpret_cast<sockaddr*>(&address), sizeof address)) die("connect");
        const int one = 1;
        setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);

        constexpr std::string_view upgrade =
            "GET /hetu/bench HTTP/1.1\r\nHost: bench\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
        if (send(fd_, upgrade.data(), upgrade.size(), 0) != static_cast<ssize_t>(upgrade.size())) die("send upgrade");
        std::size_t end;
        while ((end = in_.find("\r\n\r\n")) == std::string::npos) read_more();
        if (in_.compare(0, 12, "HTTP/1.1 101")) die(in_.c_str());
        at_ = end + 4;

        // hello：zlib 层发空的，crypto 层发公钥
        unsigned char secret[crypto_scalarmult_SCALARBYTES], open_key[crypto_scalarmult_BYTES], shared[crypto_scalarmult_BYTES];
        randombytes_buf(secret, sizeof secret);
        crypto_scalarmult_base(open_key, secret);
        std::string hello(1, static_cast<char>(0x92));
        pack_bin(hello, {});
        pack_bin(hello, {reinterpret_cast<char*>(open_key), sizeof open_key});
        send_frame(reinterpret_cast<const unsigned char*>(hello.data()), hello.size());

        // 回复：[压缩字典, 服务端公钥]
        const unsigned char* data;
        std::size_t size;
        while (!next_frame(data, size)) read_more();
        if (size < 1 || data[0] != 0x92) die("bad handshake reply");
        std::string_view rest(reinterpret_cast<const char*>(data) + 1, size - 1);
        dictionary_ = take_bin(rest);
        const std::string server_key = take_bin(rest);
        if (server_key.size() != sizeof open_key) die("bad server key");
        if (crypto_scalarmult(shared, secret, reinterpret_cast<const unsigned char*>(server_key.data()))) die("key exchange");
        crypto_generichash(key_, sizeof key_, shared, sizeof shared, nullptr, 0);

        if (deflateInit(&deflate_, 1) != Z_OK || inflateInit(&inflate_) != Z_OK) die("zlib");
        deflateSetDictionary(&deflate_, dictionary(), static_cast<uInt>(dictionary_.size()));
    }

    const Bytef* dictionary() const { return reinterpret_cast<const Bytef*>(dictionary_.data()); }

    static std::string take_bin(std::string_view& from) {
        const auto byte = [&](std::size_t i) { return i < from.size() ? static_cast<unsigned char>(from[i]) : (die("bad handshake reply"), 0); };
        std::size_t head = 2, size = byte(1);
        if (byte(0) == 0xc5) {
            head = 3;
            size = size << 8 | byte(2);
        } else if (byte(0) != 0xc4) {
            die("bad handshake reply");
        }
        if (from.size() < head + size) die("bad handshake reply");
        std::string out(from.substr(head, size));
        from.remove_prefix(head + size);
        return out;
    }

    void send_frame(const unsigned char* data, std::size_t size) {
        unsigned char frame[4096];
        std::size_t head = 2;
        frame[0] = 0x82;
        if (size < 126) {
            frame[1] = static_cast<unsigned char>(0x80 | size);
        } else {
            frame[1] = 0x80 | 126;
            frame[2] = static_cast<unsigned char>(size >> 8);
            frame[3] = static_cast<unsigned char>(size);
            head = 4;
        }
        constexpr unsigned char mask[4] = {0x12, 0x34, 0x56, 0x78};
        std::memcpy(frame + head, mask, 4);
        head += 4;
        for (std::size_t i = 0; i < size; i++) frame[head + i] = data[i] ^ mask[i & 3];
        if (send(fd_, frame, head + size, MSG_NOSIGNAL) != static_cast<ssize_t>(head + size)) die("send");
    }

    void read_more() {
        if (at_ == in_.size()) {
            in_.clear();
            at_ = 0;
        }
        char buffer[16384];
        const ssize_t n = recv(fd_, buffer, sizeof buffer, 0);
        if (n <= 0) die("the server closed the connection");
        in_.append(buffer, static_cast<std::size_t>(n));
    }

    bool next_frame(const unsigned char*& data, std::size_t& size) {
        const auto* p = reinterpret_cast<const unsigned char*>(in_.data()) + at_;
        const std::size_t have = in_.size() - at_;
        if (have < 2) return false;
        std::size_t head = 2;
        size = p[1] & 0x7f;
        if (size == 126) {
            if (have < 4) return false;
            size = static_cast<std::size_t>(p[2]) << 8 | p[3];
            head = 4;
        } else if (size == 127) {
            die("frame too big");
        }
        if (have < head + size) return false;
        if (p[0] != 0x82) die("the server closed the connection");
        data = p + head;
        at_ += head + size;
        return true;
    }

    std::string_view open_reply(const unsigned char* data, std::size_t size) {
        unsigned char zipped[8192];
        if (size < crypto_aead_chacha20poly1305_IETF_ABYTES || size > sizeof zipped) die("bad reply size");
        Nonce nonce;
        make_nonce(nonce, 0x00, ++received_);
        unsigned long long zipped_size;
        if (crypto_aead_chacha20poly1305_ietf_decrypt(zipped, &zipped_size, nullptr, data, size, nullptr, 0, nonce, key_)) die("bad signature");
        inflate_.next_in = zipped;
        inflate_.avail_in = static_cast<uInt>(zipped_size);
        inflate_.next_out = reinterpret_cast<Bytef*>(reply_);
        inflate_.avail_out = sizeof reply_;
        int status = inflate(&inflate_, Z_SYNC_FLUSH);
        if (status == Z_NEED_DICT) {  // 第一条回复，解出流头之后才能给字典
            inflateSetDictionary(&inflate_, dictionary(), static_cast<uInt>(dictionary_.size()));
            status = inflate(&inflate_, Z_SYNC_FLUSH);
        }
        if (status != Z_OK && status != Z_BUF_ERROR) die("inflate");
        return {reply_, sizeof reply_ - inflate_.avail_out};
    }

    void check_reply(std::string_view reply) const {
        // ["rsp", [...
        if (options_.workload == "hello_world" ? reply != "\x92\xa3rsp\x91\xac世界收到" : !reply.starts_with("\x92\xa3rsp\x91")) die("unexpected reply");
    }

    const Options& options_;
    std::mt19937_64 random_;
    int fd_ = -1;
    std::string in_;
    std::size_t at_ = 0;
    std::string dictionary_;
    unsigned char key_[crypto_aead_chacha20poly1305_IETF_KEYBYTES];
    std::uint64_t sent_ = 0, received_ = 0;
    z_stream deflate_{}, inflate_{};
    char reply_[16384];
    std::deque<double> waiting_;  // 还没回的那些调用，延迟各从什么时候算起
};

// ============ 压 ============

struct Result {
    std::uint64_t calls = 0;
    std::vector<float> latencies;  // 毫秒
};

void run(const Options& options, int index, Result& result) {
    cpu_set_t cpu;
    CPU_ZERO(&cpu);
    CPU_SET(options.cpus[static_cast<std::size_t>(index)], &cpu);
    pthread_setaffinity_np(pthread_self(), sizeof cpu, &cpu);

    std::deque<Connection> connections;
    const int epoll = epoll_create1(0);
    for (int i = 0; i < options.connections; i++) {
        Connection& c = connections.emplace_back(options, static_cast<std::uint64_t>(index * 1000 + i + 1));
        epoll_event event{};
        event.events = EPOLLIN;
        event.data.ptr = &c;
        epoll_ctl(epoll, EPOLL_CTL_ADD, c.fd(), &event);
    }
    ready++;
    while (begin_at.load() == kNever) usleep(1000);
    const double begin = begin_at, end = end_at;
    const bool paced = options.rate > 0;
    result.latencies.reserve(1 << 20);
    for (Connection& c : connections) {
        c.next_at = now();
        if (paced) c.schedule();
        else c.call(now());
    }

    epoll_event events[256];
    for (double t = now(); t < end; t = now()) {
        if (paced) {
            for (Connection& c : connections) {
                for (; c.next_at <= t; c.schedule()) c.call(c.next_at);
            }
        }
        // 定速时不睡：睡醒的误差比要量的延迟还大
        const int n = epoll_wait(epoll, events, 256, paced ? 0 : 1000);
        if (n < 0 || (n == 0 && !paced)) die("the server stopped responding");
        for (int i = 0; i < n; i++) {
            Connection& c = *static_cast<Connection*>(events[i].data.ptr);
            c.receive([&](double since) {
                const double done = now();
                if (since >= begin && done < end) {
                    // 闭环时每 16 次抽一次，够算分位数了
                    if (++result.calls % 16 == 0 || paced) result.latencies.push_back(static_cast<float>((done - since) * 1e3));
                }
                if (!paced) c.call(done);
            });
        }
    }
    close(epoll);
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 7) die("usage: loadgen PORT CONNECTIONS_PER_THREAD CPUS WARMUP SECONDS WORKLOAD [CALLS_PER_SECOND]");
    if (sodium_init() < 0) die("libsodium");
    Options options;
    options.port = std::atoi(argv[1]);
    options.connections = std::atoi(argv[2]);
    for (char* cpu = std::strtok(argv[3], ","); cpu; cpu = std::strtok(nullptr, ",")) options.cpus.push_back(std::atoi(cpu));
    options.warmup = std::atof(argv[4]);
    options.seconds = std::atof(argv[5]);
    options.workload = argv[6];
    const int threads = static_cast<int>(options.cpus.size());
    if (argc > 7) options.rate = std::atof(argv[7]) / (threads * options.connections);

    std::vector<Result> results(options.cpus.size());
    std::vector<std::thread> pool;
    for (int i = 0; i < threads; i++) pool.emplace_back(run, std::cref(options), i, std::ref(results[static_cast<std::size_t>(i)]));
    while (ready < threads) usleep(1000);
    const double begin = now() + options.warmup;
    end_at = begin + options.seconds;
    begin_at = begin;
    std::printf("BEGIN %.6f %.6f\n", begin, begin + options.seconds);
    std::fflush(stdout);
    for (std::thread& t : pool) t.join();

    std::uint64_t calls = 0;
    std::vector<float> all;
    for (const Result& r : results) {
        calls += r.calls;
        all.insert(all.end(), r.latencies.begin(), r.latencies.end());
    }
    if (all.empty()) die("no replies");
    std::sort(all.begin(), all.end());
    const auto percentile = [&](double q) { return all[static_cast<std::size_t>(static_cast<double>(all.size() - 1) * q)]; };
    std::printf("RESULT %.1f %.4f %.4f %.4f\n", static_cast<double>(calls) / options.seconds, percentile(0.5), percentile(0.99), percentile(0.999));
}
