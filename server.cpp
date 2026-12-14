// server.cpp — ReservationServer, варіант 8 ReserveDesk (Windows).
//
// IPC №1: TCP 127.0.0.1:<port> (Winsock) — клієнти A, B, C (і L1..L10 для T7), потік на кожне з'єднання.
// IPC №2: два анонімні канали (CreatePipe) до JournalService (journal.exe), який сервер сам запускає
//         через CreateProcessW з перенаправленими stdin/stdout.
//
// Сервер — єдиний власник стану ресурсів S1..S3. Зміна стану (RESERVE / CANCEL / EXPIRE):
//   1) перевірка стану, 2) запис у журнал і ACK від JournalService, 3) застосування зміни.
//   Усі три кроки — під g_changeMtx, тому «перевірити і забронювати» — одна серіалізована дія.
//   Короткі читання/записи полів ресурсу — під g_stateMtx (його НЕ тримаємо під час I/O).
//
// Збирання: cl /nologo /std:c++17 /EHsc /O2 /W3 /utf-8 server.cpp /Fe:server.exe
// Запуск:   server.exe --port 50707
#include "common.h"

#include <psapi.h>      // GetProcessMemoryInfo

#include <atomic>
#include <condition_variable>
#include <cstring>
#include <iostream>
#include <memory>
#include <thread>

#pragma comment(lib, "Psapi.lib")

// ---------------------------------------------------------------------------
// Журнал сервера (server_journal.csv) + дубль у консоль
// ---------------------------------------------------------------------------
static CsvLog g_log;
static std::mutex g_printMtx;

static void Log(const std::string &clientId, const std::string &ridOrEvent, const std::string &op,
                const std::string &result)
{
    g_log.Write(clientId, ridOrEvent, op, result);
    if (clientId.size() >= 2 && clientId[0] == 'L' && op.compare(0, 5, "PROBE") == 0)
        return;                                   // PROBE тестових клієнтів T7 — лише у файл, не в консоль
    std::lock_guard<std::mutex> g(g_printMtx);
    std::printf("[%s] %-3s %-8s %-22s -> %s\n", TimeStamp().c_str() + 11, clientId.c_str(), ridOrEvent.c_str(),
                op.c_str(), result.c_str());
    std::fflush(stdout);
}

// ---------------------------------------------------------------------------
// JournalService: запуск, обмін через два анонімні канали, завершення
// ---------------------------------------------------------------------------
enum CallResult { CALL_OK, CALL_NAK, CALL_DEAD, CALL_TIMEOUT };

class JournalHelper {
public:
    bool Start(std::string &err);
    CallResult Call(const std::string &op, const std::string &args, std::string &data,
                    DWORD timeoutMs = REPLY_TIMEOUT_MS);
    void Stop();
    DWORD Pid() const { return pid_; }
    bool Alive()
    {
        std::lock_guard<std::mutex> g(m_);
        return alive_;
    }

private:
    void ReaderLoop();

    HANDLE toHelper_ = NULL;     // сервер пише команди   → stdin помічника
    HANDLE fromHelper_ = NULL;   // сервер читає відповіді ← stdout помічника
    HANDLE process_ = NULL;
    DWORD pid_ = 0;
    std::thread reader_;

    std::mutex callMtx_;         // лише одна транзакція «команда → ACK» одночасно
    std::mutex m_;
    std::condition_variable cv_;
    bool alive_ = false;
    unsigned long long seq_ = 0;       // номер останньої надісланої команди
    unsigned long long lastSeq_ = 0;   // номер останньої отриманої відповіді
    std::string lastReply_;
};

bool JournalHelper::Start(std::string &err)
{
    SECURITY_ATTRIBUTES sa{};
    sa.nLength = sizeof(sa);
    sa.bInheritHandle = TRUE;            // кінці для дочірнього процесу мають успадковуватися

    HANDLE childIn = NULL, childOut = NULL;
    if (!CreatePipe(&childIn, &toHelper_, &sa, 0)) {         // канал команд: сервер → помічник
        err = "CreatePipe(command) error " + std::to_string(GetLastError());
        return false;
    }
    if (!CreatePipe(&fromHelper_, &childOut, &sa, 0)) {      // канал відповідей: помічник → сервер
        err = "CreatePipe(reply) error " + std::to_string(GetLastError());
        CloseHandle(childIn);
        CloseHandle(toHelper_);
        return false;
    }
    // Кінці, що лишаються в сервері, не повинні потрапити в дочірній процес,
    // інакше помічник не побачить EOF, коли сервер закриє свій кінець запису
    SetHandleInformation(toHelper_, HANDLE_FLAG_INHERIT, 0);
    SetHandleInformation(fromHelper_, HANDLE_FLAG_INHERIT, 0);

    // stderr помічника — консоль сервера (діагностика окремо від протокольного stdout)
    HANDLE errOut = GetStdHandle(STD_ERROR_HANDLE);
    if (errOut != NULL && errOut != INVALID_HANDLE_VALUE)
        SetHandleInformation(errOut, HANDLE_FLAG_INHERIT, HANDLE_FLAG_INHERIT);

    // journal.exe шукаємо в тій самій папці, що й server.exe
    wchar_t self[MAX_PATH];
    DWORD n = GetModuleFileNameW(NULL, self, MAX_PATH);
    std::wstring exe(self, n);
    exe = exe.substr(0, exe.find_last_of(L"\\/") + 1) + L"journal.exe";
    std::wstring cmd = L"\"" + exe + L"\" --csv reservations.csv";   // буфер має бути змінюваним

    STARTUPINFOW si{};
    si.cb = sizeof(si);
    si.dwFlags = STARTF_USESTDHANDLES;
    si.hStdInput = childIn;
    si.hStdOutput = childOut;
    si.hStdError = errOut;
    PROCESS_INFORMATION pi{};
    BOOL ok = CreateProcessW(exe.c_str(), &cmd[0], NULL, NULL, TRUE /* успадкувати stdin/stdout/stderr */, 0, NULL,
                             NULL, &si, &pi);
    DWORD e = GetLastError();
    CloseHandle(childIn);                // копії, переданi помічнику, серверу не потрібні
    CloseHandle(childOut);
    if (!ok) {
        CloseHandle(toHelper_);
        CloseHandle(fromHelper_);
        toHelper_ = fromHelper_ = NULL;
        err = "CreateProcessW(journal.exe) error " + std::to_string(e);
        return false;
    }
    CloseHandle(pi.hThread);
    process_ = pi.hProcess;
    pid_ = pi.dwProcessId;
    alive_ = true;
    reader_ = std::thread(&JournalHelper::ReaderLoop, this);   // єдиний читач каналу відповідей
    return true;
}

// Окремий потік читає відповіді помічника. EOF / помилка → помічник недоступний.
void JournalHelper::ReaderLoop()
{
    LineBuffer lb;
    std::string line;
    DWORD err = 0;
    for (;;) {
        ReadResult r = ReadLinePipe(fromHelper_, lb, line, MAX_RESPONSE, err);
        if (r != ReadResult::Line) {
            {
                std::lock_guard<std::mutex> g(m_);
                alive_ = false;
            }
            cv_.notify_all();
            Log("-", "HELPER", "READ_REPLY",
                r == ReadResult::Closed ? "EOF: JournalService closed pipe" : "error " + std::to_string(err));
            return;
        }
        std::vector<std::string> f = Split(line, ';');                 // ACK;<seq>;<data> або NAK;<seq>;<reason>
        unsigned long long s = 0;
        if (f.size() >= 2 && ParseUInt(f[1], s)) {
            std::lock_guard<std::mutex> g(m_);
            lastSeq_ = s;
            lastReply_ = line;
        }
        cv_.notify_all();
    }
}

CallResult JournalHelper::Call(const std::string &op, const std::string &args, std::string &data, DWORD timeoutMs)
{
    std::lock_guard<std::mutex> one(callMtx_);
    unsigned long long seq;
    {
        std::lock_guard<std::mutex> g(m_);
        if (!alive_) return CALL_DEAD;
        seq = ++seq_;
    }
    std::string msg = "J;" + std::to_string(seq) + ";" + op + (args.empty() ? "" : ";" + args) + "\n";
    if (!WriteAllHandle(toHelper_, msg)) {                           // ERROR_NO_DATA / BROKEN_PIPE
        std::lock_guard<std::mutex> g(m_);
        alive_ = false;
        return CALL_DEAD;
    }
    std::unique_lock<std::mutex> lk(m_);
    cv_.wait_for(lk, std::chrono::milliseconds(timeoutMs), [&] { return !alive_ || lastSeq_ == seq; });
    if (lastSeq_ == seq) {
        std::vector<std::string> f = Split(lastReply_, ';');
        data = f.size() >= 3 ? f[2] : "";
        return f[0] == "ACK" ? CALL_OK : CALL_NAK;
    }
    return alive_ ? CALL_TIMEOUT : CALL_DEAD;                        // тайм-аут → результат невідомий
}

void JournalHelper::Stop()
{
    if (toHelper_) {
        CloseHandle(toHelper_);          // EOF у каналі команд → помічник завершується сам
        toHelper_ = NULL;
    }
    if (process_) {
        if (WaitForSingleObject(process_, 5000) == WAIT_TIMEOUT) {
            Log("-", "HELPER", "STOP", "no exit in 5 s, TerminateProcess");
            TerminateProcess(process_, 1);
            WaitForSingleObject(process_, 2000);
        }
    }
    if (reader_.joinable()) reader_.join();                          // читання відповідей завершено
    if (process_) {
        DWORD code = 0;
        GetExitCodeProcess(process_, &code);
        Log("-", "HELPER", "STOP", "JournalService PID " + std::to_string(pid_) + " exit code " + std::to_string(code));
        CloseHandle(process_);
        process_ = NULL;
    }
    if (fromHelper_) {
        CloseHandle(fromHelper_);
        fromHelper_ = NULL;
    }
}

static JournalHelper g_helper;

// ---------------------------------------------------------------------------
// Прикладний стан: три ресурси
// ---------------------------------------------------------------------------
struct Resource {
    const char *name;
    bool reserved;
    std::string owner;
    long long expiresAt;        // NowMs(), коли спливає lease
    bool expireFailLogged;
};
static Resource g_res[3] = {{"S1", false, "", 0, false}, {"S2", false, "", 0, false}, {"S3", false, "", 0, false}};
static std::mutex g_stateMtx;   // поля g_res
static std::mutex g_changeMtx;  // серіалізує всі зміни стану (разом з ACK журналу)

static int FindResource(const std::string &name)
{
    for (int i = 0; i < 3; i++)
        if (name == g_res[i].name) return i;
    return -1;
}

// ---------------------------------------------------------------------------
// Клієнтські з'єднання
// ---------------------------------------------------------------------------
struct Client {
    SOCKET s = INVALID_SOCKET;
    std::string id;                    // після HELLO: A, B, C, L1..L10 (захищено g_clientsMtx)
    unsigned long long lastRid = 0;    // request_id має зростати в межах з'єднання
    std::mutex sendMtx;                // один писач у сокет: RES і EVT не перемішуються
};

static std::mutex g_clientsMtx;
static std::vector<std::shared_ptr<Client>> g_clients;
static std::mutex g_threadsMtx;
static std::vector<std::thread> g_threads;

static std::atomic<bool> g_stop{false};
static std::mutex g_stopMtx;
static std::condition_variable g_stopCv;
static SOCKET g_listen = INVALID_SOCKET;

static std::string ClientId(const std::shared_ptr<Client> &c)
{
    std::lock_guard<std::mutex> g(g_clientsMtx);
    return c->id.empty() ? "-" : c->id;
}

// Надіслати рядок клієнту під його mutex запису. Невдача (у т.ч. тайм-аут SO_SNDTIMEO) → від'єднати.
static bool SendLine(const std::shared_ptr<Client> &c, const std::string &line)
{
    std::lock_guard<std::mutex> g(c->sendMtx);
    if (c->s == INVALID_SOCKET) return false;
    if (SendAll(c->s, line + "\n")) return true;
    shutdown(c->s, SD_BOTH);           // потік читання цього клієнта отримає помилку і прибере ресурси
    return false;
}

// Подія всім підключеним клієнтам, що пройшли HELLO
static void Broadcast(const std::string &evt)
{
    std::vector<std::shared_ptr<Client>> list;
    {
        std::lock_guard<std::mutex> g(g_clientsMtx);
        for (auto &c : g_clients)
            if (!c->id.empty()) list.push_back(c);
    }
    for (auto &c : list)                // надсилаємо БЕЗ утримання g_clientsMtx
        if (!SendLine(c, evt)) Log(ClientId(c), "EVT", "SEND", "failed, client disconnected");
}

// ---------------------------------------------------------------------------
// Автоматичне звільнення (lease)
// ---------------------------------------------------------------------------
struct Expired {
    std::string res, owner;
};

// Викликати, утримуючи g_changeMtx. Події повертаються, щоб розіслати їх уже ПІСЛЯ звільнення mutex.
static std::vector<Expired> ExpireDueLocked()
{
    std::vector<Expired> done;
    long long now = NowMs();
    for (auto &r : g_res) {
        std::string owner;
        {
            std::lock_guard<std::mutex> g(g_stateMtx);
            if (!r.reserved || now < r.expiresAt) continue;
            owner = r.owner;
        }
        std::string data;
        CallResult rc = g_helper.Call("EXPIRE", std::string(r.name) + ";" + owner, data);
        if (rc != CALL_OK) {               // без ACK журналу стан не змінюємо
            if (!r.expireFailLogged) Log(owner, "EXPIRED", std::string("EXPIRE ") + r.name, "HELPER_ERROR, not applied");
            r.expireFailLogged = true;
            continue;
        }
        {
            std::lock_guard<std::mutex> g(g_stateMtx);
            r.reserved = false;
            r.owner.clear();
            r.expiresAt = 0;
            r.expireFailLogged = false;
        }
        Log(owner, "EXPIRED", std::string("EXPIRE ") + r.name, "OK, journal ACK");
        done.push_back({r.name, owner});
    }
    return done;
}

static void BroadcastExpired(const std::vector<Expired> &v)
{
    for (auto &e : v) Broadcast("EVT;EXPIRED;" + e.res + ";" + e.owner);
}

// Потік таймера: кожні 50 мс перевіряє дедлайни — працює і без запитів клієнтів
static void ExpiryThread()
{
    for (;;) {
        {
            std::unique_lock<std::mutex> lk(g_stopMtx);
            if (g_stopCv.wait_for(lk, std::chrono::milliseconds(50), [] { return g_stop.load(); })) return;
        }
        std::vector<Expired> ev;
        {
            std::lock_guard<std::mutex> g(g_changeMtx);
            ev = ExpireDueLocked();
        }
        BroadcastExpired(ev);
    }
}

// ---------------------------------------------------------------------------
// CPU і RAM власного процесу (для T7)
// ---------------------------------------------------------------------------
static unsigned long long CpuTimeMs()
{
    FILETIME c, e, k, u;
    if (!GetProcessTimes(GetCurrentProcess(), &c, &e, &k, &u)) return 0;
    ULARGE_INTEGER kk, uu;
    kk.LowPart = k.dwLowDateTime;
    kk.HighPart = k.dwHighDateTime;
    uu.LowPart = u.dwLowDateTime;
    uu.HighPart = u.dwHighDateTime;
    return (kk.QuadPart + uu.QuadPart) / 10000;   // одиниці по 100 нс → мс (kernel + user)
}

static unsigned long long WorkingSetKb()
{
    PROCESS_MEMORY_COUNTERS pmc{};
    if (!GetProcessMemoryInfo(GetCurrentProcess(), &pmc, sizeof(pmc))) return 0;
    return (unsigned long long)pmc.WorkingSetSize / 1024;
}

// ---------------------------------------------------------------------------
// Обробка одного запиту: REQ;<rid>;<client_id>;<OP>;<args...>
// ---------------------------------------------------------------------------
static bool ValidClientId(const std::string &id)
{
    if (id == "A" || id == "B" || id == "C") return true;
    unsigned long long n = 0;
    return id.size() >= 2 && id[0] == 'L' && id[1] != '0' && ParseUInt(id.substr(1), n) && n >= 1 && n <= 10;
}

static std::string HandleRequest(const std::shared_ptr<Client> &c, const std::string &line, bool &quit)
{
    std::vector<std::string> f = Split(line, ';');
    unsigned long long rid = 0;
    if (f.size() < 4 || f[0] != "REQ" || !ParseUInt(f[1], rid) || rid == 0) {
        Log(ClientId(c), "0", "BAD_FRAME", "ERR BAD_REQUEST");
        return "RES;0;ERR;BAD_REQUEST";
    }
    const std::string R = "RES;" + std::to_string(rid) + ";";
    const std::string &op = f[3];
    std::vector<std::string> a(f.begin() + 4, f.end());
    std::string opText = op + (a.empty() ? "" : " " + Join(a, 0, ' '));
    std::string me = ClientId(c);
    std::string resp;
    std::vector<Expired> events;

    auto ok = [&](const std::string &data) { return R + "OK" + (data.empty() ? "" : ";" + data); };
    auto er = [&](const char *code) { return R + "ERR;" + code; };

    if (rid <= c->lastRid) {
        resp = er("DUPLICATE");                          // request_id має бути унікальним (зростаючим)
    } else {
        c->lastRid = rid;
        bool hello = me != "-";
        if (op == "METRICS") {                           // діагностика для T7, без зміни стану; дозволено до HELLO
            size_t n;
            {
                std::lock_guard<std::mutex> g(g_clientsMtx);
                n = g_clients.size();
            }
            resp = a.empty() ? ok(std::to_string(CpuTimeMs()) + ";" + std::to_string(WorkingSetKb()) + ";" +
                                  std::to_string(n))
                             : er("BAD_REQUEST");
        } else if (op == "HELLO") {
            if (hello) resp = er("BAD_STATE");
            else if (a.size() != 1 || !ValidClientId(a[0]) || f[2] != a[0]) resp = er("BAD_REQUEST");
            else {
                std::lock_guard<std::mutex> g(g_clientsMtx);
                bool busy = false;
                for (auto &o : g_clients)
                    if (o->id == a[0]) busy = true;        // такий ID уже має інше відкрите з'єднання
                if (busy) resp = er("DUPLICATE");
                else {
                    c->id = a[0];
                    resp = ok("WELCOME;" + a[0] + ";" + std::to_string(GetCurrentProcessId()) + ";" +
                              std::to_string(g_helper.Pid()));
                }
            }
        } else if (!hello) {
            resp = er("BAD_STATE");                       // спочатку HELLO
        } else if (f[2] != me) {
            resp = er("BAD_REQUEST");                     // client_id не збігається з прив'язаним
        } else if (op == "PROBE") {
            // Безпечна операція: token через другий IPC до помічника і назад
            if (a.size() != 1 || a[0].empty() || a[0].size() > 64) resp = er("BAD_REQUEST");
            else {
                std::string data;
                CallResult rc = g_helper.Call("PROBE", a[0], data);
                if (rc == CALL_OK && data == a[0]) resp = ok(data + ";" + std::to_string(g_helper.Pid()));
                else resp = er("HELPER_ERROR");
            }
        } else if (op == "RESERVE") {
            unsigned long long ttl = 0;
            int idx = a.size() == 2 ? FindResource(a[0]) : -1;
            if (a.size() != 2) resp = er("BAD_REQUEST");
            else if (idx < 0) resp = er("NOT_FOUND");
            else if (!ParseUInt(a[1], ttl) || ttl < 3000 || ttl > 30000) resp = er("BAD_REQUEST");
            else {
                std::lock_guard<std::mutex> g(g_changeMtx);       // перевірка + журнал + зміна — одна дія
                events = ExpireDueLocked();
                bool busy;
                {
                    std::lock_guard<std::mutex> s(g_stateMtx);
                    busy = g_res[idx].reserved;
                }
                if (busy) resp = er("CONFLICT");
                else {
                    std::string data;
                    CallResult rc = g_helper.Call("RESERVE", a[0] + ";" + me + ";" + a[1], data);
                    if (rc == CALL_OK) {
                        std::lock_guard<std::mutex> s(g_stateMtx);
                        g_res[idx].reserved = true;
                        g_res[idx].owner = me;
                        g_res[idx].expiresAt = NowMs() + (long long)ttl;
                        resp = ok(a[0] + ";RESERVED;" + me + ";" + a[1]);
                    } else {
                        resp = er("HELPER_ERROR");
                        if (rc == CALL_TIMEOUT) Log(me, std::to_string(rid), opText, "journal timeout: result UNKNOWN");
                    }
                }
            }
        } else if (op == "CANCEL") {
            int idx = a.size() == 1 ? FindResource(a[0]) : -1;
            if (a.size() != 1) resp = er("BAD_REQUEST");
            else if (idx < 0) resp = er("NOT_FOUND");
            else {
                std::lock_guard<std::mutex> g(g_changeMtx);
                events = ExpireDueLocked();
                bool mine;
                {
                    std::lock_guard<std::mutex> s(g_stateMtx);
                    mine = g_res[idx].reserved && g_res[idx].owner == me;   // лише власник чинного бронювання
                }
                if (!mine) resp = er("CONFLICT");
                else {
                    std::string data;
                    CallResult rc = g_helper.Call("CANCEL", a[0] + ";" + me, data);
                    if (rc == CALL_OK) {
                        std::lock_guard<std::mutex> s(g_stateMtx);
                        g_res[idx].reserved = false;
                        g_res[idx].owner.clear();
                        g_res[idx].expiresAt = 0;
                        resp = ok(a[0] + ";FREE");
                    } else {
                        resp = er("HELPER_ERROR");
                        if (rc == CALL_TIMEOUT) Log(me, std::to_string(rid), opText, "journal timeout: result UNKNOWN");
                    }
                }
            }
        } else if (op == "STATUS") {
            int idx = a.size() == 1 ? FindResource(a[0]) : -1;
            if (a.size() != 1) resp = er("BAD_REQUEST");
            else if (idx < 0) resp = er("NOT_FOUND");
            else {
                std::lock_guard<std::mutex> s(g_stateMtx);
                const Resource &r = g_res[idx];
                long long left = r.reserved ? r.expiresAt - NowMs() : 0;
                if (left < 0) left = 0;
                resp = r.reserved ? ok(a[0] + ";RESERVED;" + r.owner + ";" + std::to_string(left))
                                  : ok(a[0] + ";FREE;-;0");
            }
        } else if (op == "LIST") {
            if (!a.empty()) resp = er("BAD_REQUEST");
            else {
                std::string list;
                std::lock_guard<std::mutex> s(g_stateMtx);
                long long now = NowMs();
                for (int i = 0; i < 3; i++) {
                    const Resource &r = g_res[i];
                    if (i) list += ",";
                    list += std::string(r.name) + "=";
                    if (r.reserved) {
                        long long left = r.expiresAt - now;
                        list += "RESERVED:" + r.owner + ":" + std::to_string(left < 0 ? 0 : left);
                    } else {
                        list += "FREE";
                    }
                }
                resp = ok(list);
            }
        } else if (op == "QUIT") {
            resp = a.empty() ? ok("BYE") : er("BAD_REQUEST");
            quit = a.empty();
        } else {
            resp = er("UNKNOWN_OP");
        }
    }
    BroadcastExpired(events);             // події, що виникли під час операції, — вже без mutex
    Log(ClientId(c), std::to_string(rid), opText, resp.substr(R.size()));
    return resp;
}

// Потік одного клієнта: читає рядки до LF, відповідає, прибирає ресурси після розриву
static void ServeClient(std::shared_ptr<Client> c)
{
    LineBuffer lb;
    std::string line, reason;
    int err = 0;
    bool quit = false;
    while (!quit) {
        ReadResult r = ReadLineSocket(c->s, lb, line, MAX_REQUEST, err);
        if (r == ReadResult::Closed) { reason = "EOF (recv = 0)"; break; }
        if (r == ReadResult::Error) { reason = "recv error " + std::to_string(err); break; }
        if (r == ReadResult::TooLong) {
            SendLine(c, "RES;0;ERR;BAD_REQUEST");
            reason = "frame longer than 512 bytes";
            break;
        }
        std::string resp = HandleRequest(c, line, quit);
        if (!SendLine(c, resp)) { reason = "send failed"; break; }
        if (quit) reason = "QUIT";
    }
    std::string id = ClientId(c);
    {
        std::lock_guard<std::mutex> g(g_clientsMtx);   // звільнити ID і прибрати зі списку розсилки
        for (size_t i = 0; i < g_clients.size(); i++)
            if (g_clients[i] == c) { g_clients.erase(g_clients.begin() + i); break; }
    }
    {
        std::lock_guard<std::mutex> g(c->sendMtx);
        shutdown(c->s, SD_BOTH);
        closesocket(c->s);
        c->s = INVALID_SOCKET;
    }
    Log(id, "-", "DISCONNECT", reason);
}

static void AcceptThread()
{
    for (;;) {
        sockaddr_in addr{};
        socklen_t len = sizeof(addr);
        SOCKET s = accept(g_listen, (sockaddr *)&addr, &len);     // новий сокет для конкретного клієнта
        if (s == INVALID_SOCKET) {
            if (g_stop) return;
            Log("-", "-", "ACCEPT", "error " + std::to_string(WSAGetLastError()));
            Sleep(100);
            continue;
        }
        SetSocketTimeout(s, SO_SNDTIMEO, 3000);   // повільний одержувач: 3 с на запис, далі — від'єднання
        auto c = std::make_shared<Client>();
        c->s = s;
        {
            std::lock_guard<std::mutex> g(g_clientsMtx);
            g_clients.push_back(c);
        }
        Log("-", "-", "CONNECT", "new connection");
        std::lock_guard<std::mutex> g(g_threadsMtx);
        g_threads.emplace_back(ServeClient, c);
    }
}

// ---------------------------------------------------------------------------
int main(int argc, char *argv[])
{
    int port = DEFAULT_PORT;
    for (int i = 1; i + 1 < argc; i++)
        if (std::strcmp(argv[i], "--port") == 0) port = std::atoi(argv[i + 1]);
    if (port <= 0 || port > 65535) {
        std::printf("Usage: server --port 50707\n");
        return 1;
    }

    WSADATA wsa{};
    int rc = WSAStartup(MAKEWORD(2, 2), &wsa);
    if (rc != 0) {
        std::printf("WSAStartup error %d\n", rc);
        return 2;
    }

    // 1) Помічник запускаємо ДО створення сокетів і файлу журналу, щоб він їх не успадкував
    std::string err;
    if (!g_helper.Start(err)) {
        std::printf("Cannot start JournalService: %s\n", err.c_str());
        WSACleanup();
        return 3;
    }
    if (!g_log.Open("server_journal.csv", "server")) std::printf("Warning: cannot open server_journal.csv\n");

    // 2) Перевірка двобічного обміну з помічником
    std::string data;
    CallResult hr = g_helper.Call("PROBE", "startup", data);
    Log("-", "HELPER", "PROBE startup", hr == CALL_OK ? "ACK " + data : "no ACK");

    // 3) TCP-сервер лише на 127.0.0.1
    g_listen = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons((u_short)port);
    InetPtonA(AF_INET, "127.0.0.1", &addr.sin_addr);
    if (g_listen == INVALID_SOCKET || bind(g_listen, (const sockaddr *)&addr, (int)sizeof(addr)) == SOCKET_ERROR ||
        listen(g_listen, SOMAXCONN) == SOCKET_ERROR) {
        std::printf("Cannot listen on 127.0.0.1:%d, error %d\n", port, WSAGetLastError());
        if (g_listen != INVALID_SOCKET) closesocket(g_listen);
        g_helper.Stop();
        WSACleanup();
        return 4;
    }

    std::printf("ReservationServer PID=%lu | JournalService PID=%lu | listening 127.0.0.1:%d\n",
                (unsigned long)GetCurrentProcessId(), (unsigned long)g_helper.Pid(), port);
    std::printf("Console commands: pids, list, quit\n");
    std::fflush(stdout);
    Log("-", "-", "START", "server PID " + std::to_string(GetCurrentProcessId()) + ", helper PID " +
                               std::to_string(g_helper.Pid()) + ", port " + std::to_string(port));

    std::thread acceptThread(AcceptThread);
    std::thread expiryThread(ExpiryThread);

    // Консоль сервера
    std::string cmd;
    while (std::getline(std::cin, cmd)) {
        if (cmd == "quit") break;
        if (cmd == "pids") {
            std::lock_guard<std::mutex> g(g_clientsMtx);
            std::lock_guard<std::mutex> p(g_printMtx);
            std::printf("server PID=%lu, JournalService PID=%lu (%s), clients:", (unsigned long)GetCurrentProcessId(),
                        (unsigned long)g_helper.Pid(), g_helper.Alive() ? "alive" : "NOT available");
            for (auto &c : g_clients) std::printf(" %s", c->id.empty() ? "?" : c->id.c_str());
            std::printf("\n");
        } else if (cmd == "list") {
            std::lock_guard<std::mutex> g(g_stateMtx);
            std::lock_guard<std::mutex> p(g_printMtx);
            for (auto &r : g_res)
                std::printf("  %s %s %s\n", r.name, r.reserved ? "RESERVED" : "FREE", r.owner.c_str());
        }
    }
    if (!std::cin) {                       // консоль закрита (stdin EOF) — працюємо до Ctrl+C
        std::unique_lock<std::mutex> lk(g_stopMtx);
        g_stopCv.wait(lk, [] { return g_stop.load(); });
    }

    // Контрольоване завершення
    Log("-", "-", "SHUTDOWN", "begin");
    g_stop = true;
    g_stopCv.notify_all();
    shutdown(g_listen, SD_BOTH);
    closesocket(g_listen);                  // accept повертає помилку → потік прийому завершується
    acceptThread.join();
    {
        std::lock_guard<std::mutex> g(g_clientsMtx);
        for (auto &c : g_clients) {
            std::lock_guard<std::mutex> s(c->sendMtx);
            if (c->s != INVALID_SOCKET) shutdown(c->s, SD_BOTH);   // розбудити recv у потоках клієнтів
        }
    }
    std::vector<std::thread> threads;
    {
        std::lock_guard<std::mutex> g(g_threadsMtx);
        threads.swap(g_threads);
    }
    for (auto &t : threads) t.join();
    expiryThread.join();
    g_helper.Stop();                        // EOF у канал команд → помічник завершується; забираємо код
    Log("-", "-", "SHUTDOWN", "done");
    WSACleanup();
    return 0;
}
