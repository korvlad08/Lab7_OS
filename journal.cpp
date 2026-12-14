// journal.cpp — JournalService, допоміжний процес варіанта 8 ReserveDesk (Windows).
// Запускає сервер через CreateProcessW; stdin і stdout перенаправлені на два анонімні канали.
// Читає команди зі stdin, записує переходи стану в reservations.csv, відповідає ACK у stdout.
// Діагностика — лише в stderr (не змішується з протоколом).
//
// Внутрішній протокол (сервер → помічник):   J;<seq>;<OP>;<поля...>
//   J;7;PROBE;<token>              → ACK;7;<token>
//   J;8;RESERVE;S1;A;15000         → запис у CSV → ACK;8;OK
//   J;9;EXPIRE;S1;A                → запис у CSV → ACK;9;OK
//   J;10;CANCEL;S1;C               → запис у CSV → ACK;10;OK
//   J;11;END                       → ACK;11;BYE і завершення
//   помилка                        → NAK;<seq>;<причина>
#include "common.h"

#include <cstring>

static FILE *g_csv = nullptr;

// Записати один перехід стану і одразу скинути на диск (fflush), щоб ACK означав «збережено»
static bool WriteRow(unsigned long long seq, const std::string &op, const std::string &res, const std::string &owner,
                     const std::string &ttl)
{
    if (std::fprintf(g_csv, "%s,%lu,%llu,%s,%s,%s,%s\n", TimeStamp().c_str(), (unsigned long)GetCurrentProcessId(), seq,
                     op.c_str(), res.c_str(), owner.c_str(), ttl.c_str()) < 0)
        return false;
    return std::fflush(g_csv) == 0;
}

int main(int argc, char *argv[])
{
    const char *csvPath = "reservations.csv";
    for (int i = 1; i + 1 < argc; i++)
        if (std::strcmp(argv[i], "--csv") == 0) csvPath = argv[i + 1];

    HANDLE in = GetStdHandle(STD_INPUT_HANDLE);     // кінець читання каналу команд
    HANDLE out = GetStdHandle(STD_OUTPUT_HANDLE);   // кінець запису каналу відповідей
    if (in == INVALID_HANDLE_VALUE || out == INVALID_HANDLE_VALUE || in == NULL || out == NULL) {
        std::fprintf(stderr, "[journal] no redirected stdin/stdout, run it from server.exe\n");
        return 2;
    }

    g_csv = std::fopen(csvPath, "a");
    if (!g_csv) {
        std::fprintf(stderr, "[journal] cannot open %s\n", csvPath);
        return 2;
    }
    std::fseek(g_csv, 0, SEEK_END);
    if (std::ftell(g_csv) == 0) std::fprintf(g_csv, "time,helper_pid,seq,op,resource,owner,ttl_ms\n");
    std::fflush(g_csv);

    std::fprintf(stderr, "[journal] PID=%lu started, file %s\n", (unsigned long)GetCurrentProcessId(), csvPath);

    LineBuffer lb;
    std::string line;
    DWORD err = 0;
    int exitCode = 0;
    for (;;) {
        ReadResult r = ReadLinePipe(in, lb, line, MAX_RESPONSE, err);
        if (r == ReadResult::Closed) {                                  // сервер закрив канал — EOF
            std::fprintf(stderr, "[journal] EOF on command pipe, exiting\n");
            break;
        }
        if (r != ReadResult::Line) {
            std::fprintf(stderr, "[journal] read error %lu\n", (unsigned long)err);
            exitCode = 3;
            break;
        }

        std::vector<std::string> f = Split(line, ';');
        unsigned long long seq = 0;
        std::string reply;
        bool end = false;
        if (f.size() < 3 || f[0] != "J" || !ParseUInt(f[1], seq)) {
            reply = "NAK;0;BAD_FORMAT";
        } else {
            const std::string &op = f[2];
            std::string s = std::to_string(seq);
            if (op == "PROBE" && f.size() == 4) {
                reply = "ACK;" + s + ";" + f[3];                          // повернути той самий token
            } else if (op == "RESERVE" && f.size() == 6) {
                reply = WriteRow(seq, op, f[3], f[4], f[5]) ? "ACK;" + s + ";OK" : "NAK;" + s + ";IO_ERROR";
            } else if ((op == "EXPIRE" || op == "CANCEL") && f.size() == 5) {
                reply = WriteRow(seq, op, f[3], f[4], "") ? "ACK;" + s + ";OK" : "NAK;" + s + ";IO_ERROR";
            } else if (op == "END") {
                reply = "ACK;" + s + ";BYE";
                end = true;
            } else {
                reply = "NAK;" + s + ";UNKNOWN_OP";
            }
        }
        if (!WriteAllHandle(out, reply + "\n")) {                        // сервер закрив канал відповідей
            std::fprintf(stderr, "[journal] write to server failed %lu\n", (unsigned long)GetLastError());
            exitCode = 3;
            break;
        }
        if (end) break;
    }

    std::fclose(g_csv);
    CloseHandle(out);
    std::fprintf(stderr, "[journal] PID=%lu finished, code %d\n", (unsigned long)GetCurrentProcessId(), exitCode);
    return exitCode;
}
