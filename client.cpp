// client.cpp — клієнт ReserveDesk (Windows): інтерактивний режим і тестовий режим T7.
//
//   client --port 50707 --id A                         інтерактивний клієнт
//   client --port 50707 --id A --exec "RESERVE S1 15000|STATUS S1"   спершу виконати команди, далі — ввід
//   client --port 50707 --bench 5 [--count 50]         T7: 5 з'єднань L1..L5, по 50 PROBE
//
// Інтерактивний режим: окремий потік читає сокет постійно, тому EVT;EXPIRED з'являється
// навіть тоді, коли користувач нічого не вводить. Головний потік надсилає запит і чекає RES
// з тим самим request_id (не більше одного незавершеного запиту на з'єднання).
#include "common.h"

#include <algorithm>
#include <cctype>
#include <atomic>
#include <condition_variable>
#include <cstring>
#include <iostream>
#include <sstream>
#include <thread>

static std::mutex g_printMtx;

static void Print(const std::string &s)
{
    std::lock_guard<std::mutex> g(g_printMtx);
    std::printf("%s\n", s.c_str());
    std::fflush(stdout);
}

// ===========================================================================
// Інтерактивний клієнт
// ===========================================================================
static SOCKET g_sock = INVALID_SOCKET;
static std::string g_id;
static CsvLog g_log;

static std::mutex g_m;
static std::condition_variable g_cv;
static unsigned long long g_waitRid = 0;   // request_id, на який чекаємо відповідь
static std::string g_reply;
static bool g_haveReply = false;
static bool g_closed = false;
static unsigned long long g_nextRid = 0;

// Єдиний читач сокета: розрізняє RES (відповідь на наш запит) та EVT (подія сервера)
static void ReaderThread()
{
    LineBuffer lb;
    std::string line;
    int err = 0;
    for (;;) {
        ReadResult r = ReadLineSocket(g_sock, lb, line, MAX_RESPONSE, err);
        if (r != ReadResult::Line) {
            {
                std::lock_guard<std::mutex> g(g_m);
                g_closed = true;
            }
            g_cv.notify_all();
            std::string why = r == ReadResult::Closed ? "server closed connection"
                              : r == ReadResult::TooLong ? "frame too long"
                                                         : "recv error " + std::to_string(err);
            Print("[connection] " + why);
            g_log.Write(g_id, "-", "DISCONNECT", why);
            return;
        }
        if (line.compare(0, 4, "EVT;") == 0) {
            Print("[EVENT] " + line);
            g_log.Write(g_id, Split(line, ';').size() > 1 ? Split(line, ';')[1] : "EVT", "EVT", line);
            continue;
        }
        std::vector<std::string> f = Split(line, ';');
        unsigned long long rid = 0;
        if (f.size() >= 3 && f[0] == "RES" && ParseUInt(f[1], rid)) {
            std::lock_guard<std::mutex> g(g_m);
            if (rid == g_waitRid || rid == 0) {
                g_reply = line;
                g_haveReply = true;
                g_cv.notify_all();
                continue;
            }
        }
        Print("[unexpected] " + line);                   // запізніла відповідь після тайм-ауту тощо
    }
}

// Надіслати REQ і дочекатися RES з тим самим ID (до 10 с). Повертає рядок відповіді або "".
static std::string Request(const std::string &op, const std::vector<std::string> &args)
{
    unsigned long long rid = ++g_nextRid;
    std::string line = "REQ;" + std::to_string(rid) + ";" + g_id + ";" + op;
    for (auto &a : args) line += ";" + a;
    {
        std::lock_guard<std::mutex> g(g_m);
        if (g_closed) return "";
        g_waitRid = rid;
        g_haveReply = false;
    }
    if (line.size() + 1 > MAX_REQUEST) {
        Print("request is too long (max 512 bytes)");
        return "";
    }
    Print("-> " + line);
    if (!SendAll(g_sock, line + "\n")) {
        Print("send failed, error " + std::to_string(WSAGetLastError()));
        return "";
    }
    std::unique_lock<std::mutex> lk(g_m);
    if (!g_cv.wait_for(lk, std::chrono::milliseconds(REPLY_TIMEOUT_MS), [] { return g_haveReply || g_closed; })) {
        lk.unlock();
        Print("timeout: no reply in 10 s, result is UNKNOWN");
        g_log.Write(g_id, std::to_string(rid), op, "TIMEOUT (unknown result)");
        return "";
    }
    if (!g_haveReply) return "";
    std::string reply = g_reply;
    lk.unlock();
    Print("<- " + reply);
    g_log.Write(g_id, std::to_string(rid), op + (args.empty() ? "" : " " + Join(args, 0, ' ')), reply);
    return reply;
}

// "reserve s1 15000" → OP = RESERVE, args = {S1, 15000}
static bool ParseCommand(const std::string &text, std::string &op, std::vector<std::string> &args)
{
    if (text.find(';') != std::string::npos) {
        Print("fields must not contain ';'");
        return false;
    }
    std::istringstream in(text);
    std::string w;
    args.clear();
    if (!(in >> op)) return false;
    std::transform(op.begin(), op.end(), op.begin(), ::toupper);
    while (in >> w) args.push_back(w);
    if ((op == "RESERVE" || op == "CANCEL" || op == "STATUS") && !args.empty())
        std::transform(args[0].begin(), args[0].end(), args[0].begin(), ::toupper);   // s1 → S1
    return true;
}

static void Help()
{
    Print("Commands: RESERVE S1 15000 | CANCEL S1 | STATUS S1 | LIST | PROBE <token> | QUIT\n"
          "Local:    DROP (close connection without QUIT, test T5) | HELP");
}

static int Interactive(int port, const std::string &id, const std::string &exec)
{
    int err = 0;
    g_sock = ConnectLoopback(port, err);
    if (g_sock == INVALID_SOCKET) {
        std::printf("Cannot connect to 127.0.0.1:%d, error %d\n", port, err);
        return 2;
    }
    g_id = id;
    std::string logName = "client_" + id + ".csv";
    g_log.Open(logName.c_str(), "client");
    Print("Client " + id + " PID=" + std::to_string(GetCurrentProcessId()) + " connected to 127.0.0.1:" +
          std::to_string(port));

    std::thread reader(ReaderThread);
    int code = 0;
    std::string r = Request("HELLO", {id});
    if (r.find(";OK;") == std::string::npos) {
        Print("HELLO rejected");
        code = 3;
    } else {
        Help();
        // Команди з --exec (через '|'), потім — з клавіатури
        std::vector<std::string> queue;
        if (!exec.empty()) queue = Split(exec, '|');
        size_t qi = 0;
        std::string text;
        for (;;) {
            {
                std::lock_guard<std::mutex> g(g_m);
                if (g_closed) { code = 2; break; }
            }
            if (qi < queue.size()) text = queue[qi++];
            else {
                {
                    std::lock_guard<std::mutex> g(g_printMtx);
                    std::printf("%s> ", id.c_str());
                    std::fflush(stdout);
                }
                if (!std::getline(std::cin, text)) break;          // кінець вводу — як DROP
            }
            std::string op;
            std::vector<std::string> args;
            if (!ParseCommand(text, op, args)) continue;
            if (op == "HELP") { Help(); continue; }
            if (op == "DROP") { Print("closing connection without QUIT"); break; }
            std::string reply = Request(op, args);
            if (op == "QUIT" && reply.find(";OK;") != std::string::npos) break;
        }
    }
    shutdown(g_sock, SD_BOTH);         // розбудити потік читання
    reader.join();
    closesocket(g_sock);
    return code;
}

// ===========================================================================
// T7: N з'єднань L1..LN, кожне надсилає count PROBE, наступний — після відповіді на попередній
// ===========================================================================
struct WorkerResult {
    int ok = 0, err = 0;
    double rttSumMs = 0;
    bool ready = false;
};

static std::mutex b_m;
static std::condition_variable b_cv;
static int b_ready = 0, b_finished = 0;
static bool b_start = false, b_release = false;

// Прочитати RES із заданим ID, пропускаючи EVT
static bool ReadReply(SOCKET s, LineBuffer &lb, unsigned long long rid, std::string &line)
{
    int err = 0;
    for (;;) {
        if (ReadLineSocket(s, lb, line, MAX_RESPONSE, err) != ReadResult::Line) return false;
        if (line.compare(0, 4, "EVT;") == 0) continue;
        std::vector<std::string> f = Split(line, ';');
        unsigned long long r = 0;
        if (f.size() >= 3 && ParseUInt(f[1], r) && r == rid) return true;
    }
}

static void BenchWorker(int port, int idx, int count, WorkerResult &res)
{
    std::string id = "L" + std::to_string(idx);
    int err = 0;
    SOCKET s = ConnectLoopback(port, err);
    LineBuffer lb;
    std::string line;
    unsigned long long rid = 0;
    bool ok = s != INVALID_SOCKET;
    if (ok) {
        SetSocketTimeout(s, SO_RCVTIMEO, REPLY_TIMEOUT_MS);       // скінченний строк очікування відповіді
        rid++;
        ok = SendAll(s, "REQ;" + std::to_string(rid) + ";" + id + ";HELLO;" + id + "\n") &&
             ReadReply(s, lb, rid, line) && line.find(";OK;") != std::string::npos;
    }
    {
        std::unique_lock<std::mutex> lk(b_m);
        res.ready = ok;
        b_ready++;
        b_cv.notify_all();
        b_cv.wait(lk, [] { return b_start; });                      // старт одночасно для всіх
    }
    for (int k = 1; k <= count; k++) {
        if (!ok) { res.err++; continue; }
        std::string token = id + "-" + std::to_string(k);
        rid++;
        double t0 = NowMsPrecise();
        if (!SendAll(s, "REQ;" + std::to_string(rid) + ";" + id + ";PROBE;" + token + "\n") ||
            !ReadReply(s, lb, rid, line)) {
            ok = false;                                             // розрив або тайм-аут
            res.err++;
            continue;
        }
        double rtt = NowMsPrecise() - t0;
        if (line.find(";OK;" + token + ";") != std::string::npos) {
            res.ok++;
            res.rttSumMs += rtt;
        } else {
            res.err++;
        }
    }
    {
        std::unique_lock<std::mutex> lk(b_m);
        b_finished++;
        b_cv.notify_all();
        b_cv.wait(lk, [] { return b_release; });                    // не від'єднуватися до заміру RAM
    }
    if (s != INVALID_SOCKET) {
        if (ok) {
            rid++;
            if (SendAll(s, "REQ;" + std::to_string(rid) + ";" + id + ";QUIT\n")) ReadReply(s, lb, rid, line);
        }
        shutdown(s, SD_BOTH);
        closesocket(s);
    }
}

// METRICS через окреме службове з'єднання (без HELLO): cpu_ms;ram_kb
static bool ServerMetrics(int port, unsigned long long &cpuMs, unsigned long long &ramKb)
{
    int err = 0;
    SOCKET s = ConnectLoopback(port, err);
    if (s == INVALID_SOCKET) return false;
    SetSocketTimeout(s, SO_RCVTIMEO, REPLY_TIMEOUT_MS);
    LineBuffer lb;
    std::string line;
    bool ok = SendAll(s, "REQ;1;-;METRICS\n") && ReadReply(s, lb, 1, line);
    std::vector<std::string> f = Split(line, ';');                 // RES;1;OK;<cpu>;<ram>;<clients>
    ok = ok && f.size() >= 5 && f[2] == "OK" && ParseUInt(f[3], cpuMs) && ParseUInt(f[4], ramKb);
    shutdown(s, SD_BOTH);
    closesocket(s);
    return ok;
}

static int Bench(int port, int n, int count)
{
    if (n < 1 || n > 10 || count < 1) {
        std::printf("--bench N: N = 1..10\n");
        return 1;
    }
    std::printf("T7: N=%d, %d PROBE per client, client PID=%lu\n", n, count, (unsigned long)GetCurrentProcessId());
    std::vector<WorkerResult> res(n);
    std::vector<std::thread> th;
    for (int i = 0; i < n; i++) th.emplace_back(BenchWorker, port, i + 1, count, std::ref(res[i]));

    unsigned long long cpu0 = 0, cpu1 = 0, ram0 = 0, ram1 = 0;
    double t0, t1;
    {
        std::unique_lock<std::mutex> lk(b_m);
        b_cv.wait(lk, [&] { return b_ready == n; });               // усі підключені й пройшли HELLO
    }
    bool m0 = ServerMetrics(port, cpu0, ram0);
    {
        std::lock_guard<std::mutex> g(b_m);
        b_start = true;
        t0 = NowMsPrecise();                                         // відлік після підключення всіх
    }
    b_cv.notify_all();
    {
        std::unique_lock<std::mutex> lk(b_m);
        b_cv.wait(lk, [&] { return b_finished == n; });
        t1 = NowMsPrecise();                                         // завершився останній клієнт
    }
    bool m1 = ServerMetrics(port, cpu1, ram1);                      // RAM — до від'єднання клієнтів
    {
        std::lock_guard<std::mutex> g(b_m);
        b_release = true;
    }
    b_cv.notify_all();
    for (auto &t : th) t.join();

    int S = 0, E = 0;
    double rttSum = 0;
    for (auto &r : res) {
        S += r.ok;
        E += r.err;
        rttSum += r.rttSumMs;
    }
    double T = (t1 - t0) / 1000.0;
    double rtt = S ? rttSum / S : 0;
    double thr = T > 0 ? S / T : 0;
    long long dcpu = (m0 && m1) ? (long long)(cpu1 - cpu0) : -1;
    double cpuPct = (dcpu >= 0 && T > 0) ? 100.0 * dcpu / (T * 1000.0) : 0;

    std::printf("N   S/E       T, s    RTT avg, ms  S/T, req/s  CPU, ms  RAM, KB  CPU%%\n");
    std::printf("%-3d %3d/%-5d %-7.3f %-12.3f %-11.1f %-8lld %-8llu %.1f\n", n, S, E, T, rtt, thr, dcpu,
                m1 ? ram1 : 0ULL, cpuPct);
    std::printf("Check: S+E = %d (expected %d)\n", S + E, n * count);

    FILE *f = std::fopen("bench.csv", "a");
    if (f) {
        std::fseek(f, 0, SEEK_END);
        if (std::ftell(f) == 0) std::fprintf(f, "time,N,S,E,T_s,rtt_avg_ms,throughput_rps,cpu_ms,ram_kb,cpu_pct\n");
        std::fprintf(f, "%s,%d,%d,%d,%.3f,%.3f,%.1f,%lld,%llu,%.1f\n", TimeStamp().c_str(), n, S, E, T, rtt, thr, dcpu,
                     m1 ? ram1 : 0ULL, cpuPct);
        std::fclose(f);
    }
    return E == 0 ? 0 : 5;
}

// ===========================================================================
int main(int argc, char *argv[])
{
    int port = DEFAULT_PORT, bench = 0, count = 50;
    std::string id, exec;
    for (int i = 1; i + 1 < argc; i++) {
        if (std::strcmp(argv[i], "--port") == 0) port = std::atoi(argv[++i]);
        else if (std::strcmp(argv[i], "--id") == 0) id = argv[++i];
        else if (std::strcmp(argv[i], "--exec") == 0) exec = argv[++i];
        else if (std::strcmp(argv[i], "--bench") == 0) bench = std::atoi(argv[++i]);
        else if (std::strcmp(argv[i], "--count") == 0) count = std::atoi(argv[++i]);
    }
    if (bench == 0 && id.empty()) {
        std::printf("Usage:\n  client --port 50707 --id A [--exec \"RESERVE S1 15000|STATUS S1\"]\n"
                    "  client --port 50707 --bench 5 [--count 50]\n");
        return 1;
    }

    WSADATA wsa{};
    int rc = WSAStartup(MAKEWORD(2, 2), &wsa);
    if (rc != 0) {
        std::printf("WSAStartup error %d\n", rc);
        return 2;
    }
    int code = bench ? Bench(port, bench, count) : Interactive(port, id, exec);
    WSACleanup();
    return code;
}
