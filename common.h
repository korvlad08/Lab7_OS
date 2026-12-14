// common.h — спільний код для server.exe, client.exe і journal.exe (варіант 8 ReserveDesk, Windows).
// Протокол: текстові рядки, поля через ';', кінець повідомлення — '\n' (LF). Опис — у README.md.
#pragma once

#define WIN32_LEAN_AND_MEAN
#define _CRT_SECURE_NO_WARNINGS     // fopen, snprintf без попереджень MSVC
#include <winsock2.h>   // підключати ДО windows.h
#include <ws2tcpip.h>   // InetPtonA, socklen_t
#include <windows.h>

#include <chrono>
#include <cstdio>
#include <mutex>
#include <string>
#include <vector>

#pragma comment(lib, "Ws2_32.lib")

const int DEFAULT_PORT = 50707;
const size_t MAX_REQUEST = 512;    // запит клієнта, включно з LF
const size_t MAX_RESPONSE = 4096;  // відповідь / подія, включно з LF
const DWORD REPLY_TIMEOUT_MS = 10000;  // скінченний строк очікування відповіді (PROBE — до 10 с)

// ---------------------------------------------------------------------------
// Дрібні утиліти
// ---------------------------------------------------------------------------
inline std::vector<std::string> Split(const std::string &s, char sep)
{
    std::vector<std::string> out;
    size_t start = 0;
    for (;;) {
        size_t pos = s.find(sep, start);
        if (pos == std::string::npos) { out.push_back(s.substr(start)); break; }
        out.push_back(s.substr(start, pos - start));
        start = pos + 1;
    }
    return out;
}

inline std::string Join(const std::vector<std::string> &v, size_t from, char sep)
{
    std::string r;
    for (size_t i = from; i < v.size(); i++) {
        if (i > from) r += sep;
        r += v[i];
    }
    return r;
}

// Лише цифри, не порожній рядок, не більше 9 цифр (без переповнення)
inline bool ParseUInt(const std::string &s, unsigned long long &v)
{
    if (s.empty() || s.size() > 9) return false;
    v = 0;
    for (char ch : s) {
        if (ch < '0' || ch > '9') return false;
        v = v * 10 + (unsigned)(ch - '0');
    }
    return true;
}

// Монотонний годинник у мілісекундах: не залежить від переведення системного часу
inline long long NowMs()
{
    using namespace std::chrono;
    return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
}

inline double NowMsPrecise()
{
    using namespace std::chrono;
    return duration<double, std::milli>(steady_clock::now().time_since_epoch()).count();
}

// Локальний час для журналу: "2026-12-14 10:41:05.123"
inline std::string TimeStamp()
{
    SYSTEMTIME t;
    GetLocalTime(&t);
    char b[48];
    std::snprintf(b, sizeof(b), "%04u-%02u-%02u %02u:%02u:%02u.%03u", (unsigned)t.wYear, (unsigned)t.wMonth,
                  (unsigned)t.wDay, (unsigned)t.wHour, (unsigned)t.wMinute, (unsigned)t.wSecond,
                  (unsigned)t.wMilliseconds);
    return b;
}

// ---------------------------------------------------------------------------
// Виділення рядків з потоку байтів.
// TCP і pipe не зберігають меж повідомлень: один recv/ReadFile може повернути пів рядка
// або два рядки. Тому накопичуємо байти у буфері й віддаємо рядок лише після LF.
// ---------------------------------------------------------------------------
class LineBuffer {
public:
    void Append(const char *p, size_t n) { buf_.append(p, n); }

    // 1 — рядок готовий; 0 — потрібно ще даних; -1 — рядок довший за maxLen (помилка протоколу)
    int Take(std::string &line, size_t maxLen)
    {
        size_t pos = buf_.find('\n');
        if (pos == std::string::npos) return buf_.size() >= maxLen ? -1 : 0;
        if (pos + 1 > maxLen) return -1;
        line = buf_.substr(0, pos);
        buf_.erase(0, pos + 1);
        if (!line.empty() && line.back() == '\r') line.pop_back();   // допускаємо CRLF
        return 1;
    }

private:
    std::string buf_;
};

enum class ReadResult { Line, Closed, Error, TooLong };

// Прочитати один рядок із сокета. err — код WSAGetLastError() при Error.
inline ReadResult ReadLineSocket(SOCKET s, LineBuffer &lb, std::string &line, size_t maxLen, int &err)
{
    for (;;) {
        int t = lb.Take(line, maxLen);
        if (t == 1) return ReadResult::Line;
        if (t < 0) return ReadResult::TooLong;
        char tmp[1024];
        int n = recv(s, tmp, (int)sizeof(tmp), 0);
        if (n == 0) return ReadResult::Closed;                  // peer коректно завершив потік
        if (n == SOCKET_ERROR) { err = WSAGetLastError(); return ReadResult::Error; }
        lb.Append(tmp, (size_t)n);
    }
}

// Прочитати один рядок з каналу (anonymous pipe). ERROR_BROKEN_PIPE — писач закрив канал (EOF).
inline ReadResult ReadLinePipe(HANDLE h, LineBuffer &lb, std::string &line, size_t maxLen, DWORD &err)
{
    for (;;) {
        int t = lb.Take(line, maxLen);
        if (t == 1) return ReadResult::Line;
        if (t < 0) return ReadResult::TooLong;
        char tmp[1024];
        DWORD got = 0;
        if (!ReadFile(h, tmp, (DWORD)sizeof(tmp), &got, NULL)) {
            err = GetLastError();
            return err == ERROR_BROKEN_PIPE ? ReadResult::Closed : ReadResult::Error;
        }
        if (got == 0) return ReadResult::Closed;
        lb.Append(tmp, got);
    }
}

// Повна передача: send може відправити лише частину, тому повторюємо для решти
inline bool SendAll(SOCKET s, const std::string &data)
{
    const char *p = data.data();
    int left = (int)data.size();
    while (left > 0) {
        int n = send(s, p, left, 0);
        if (n == SOCKET_ERROR || n == 0) return false;
        p += n;
        left -= n;
    }
    return true;
}

// Повний запис у канал (WriteFile теж може записати не все)
inline bool WriteAllHandle(HANDLE h, const std::string &data)
{
    const char *p = data.data();
    DWORD left = (DWORD)data.size();
    while (left > 0) {
        DWORD sent = 0;
        if (!WriteFile(h, p, left, &sent, NULL) || sent == 0) return false;
        p += sent;
        left -= sent;
    }
    return true;
}

// Тайм-аут блокуючих операцій сокета (SO_RCVTIMEO / SO_SNDTIMEO), у Windows — DWORD у мс
inline bool SetSocketTimeout(SOCKET s, int option, DWORD ms)
{
    return setsockopt(s, SOL_SOCKET, option, (const char *)&ms, (int)sizeof(ms)) == 0;
}

// Сокет, під'єднаний до 127.0.0.1:port. INVALID_SOCKET і err при помилці.
inline SOCKET ConnectLoopback(int port, int &err)
{
    SOCKET s = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (s == INVALID_SOCKET) { err = WSAGetLastError(); return INVALID_SOCKET; }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons((u_short)port);                     // порт у мережевому порядку байтів
    InetPtonA(AF_INET, "127.0.0.1", &addr.sin_addr);
    if (connect(s, (const sockaddr *)&addr, (int)sizeof(addr)) == SOCKET_ERROR) {
        err = WSAGetLastError();
        closesocket(s);
        return INVALID_SOCKET;
    }
    return s;
}

// ---------------------------------------------------------------------------
// Журнал операцій (CSV): time,pid,role,client_id,request_or_event,op,result
// ---------------------------------------------------------------------------
class CsvLog {
public:
    bool Open(const char *path, const char *role)
    {
        f_ = std::fopen(path, "a");
        if (!f_) return false;
        role_ = role;
        std::fseek(f_, 0, SEEK_END);
        if (std::ftell(f_) == 0) std::fprintf(f_, "time,pid,role,client_id,request_or_event,op,result\n");
        std::fflush(f_);
        return true;
    }
    void Write(const std::string &clientId, const std::string &ridOrEvent, const std::string &op,
               const std::string &result)
    {
        std::lock_guard<std::mutex> g(m_);
        if (!f_) return;
        std::fprintf(f_, "%s,%lu,%s,%s,%s,%s,%s\n", TimeStamp().c_str(), (unsigned long)GetCurrentProcessId(),
                     role_.c_str(), Clean(clientId).c_str(), Clean(ridOrEvent).c_str(), Clean(op).c_str(),
                     Clean(result).c_str());
        std::fflush(f_);
    }
    ~CsvLog()
    {
        if (f_) std::fclose(f_);
    }

private:
    static std::string Clean(std::string s)     // кома — роздільник CSV, у полях замінюємо на '|'
    {
        for (char &ch : s)
            if (ch == ',' || ch == '\n' || ch == '\r') ch = '|';
        return s;
    }
    FILE *f_ = nullptr;
    std::string role_;
    std::mutex m_;
};
