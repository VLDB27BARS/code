#pragma once

// Only the client calls used by mysql_backup.cpp are replaced in this fixture.
// Production builds use MySQL's own header and client library.
struct MYSQL {};
struct MYSQL_RES {};
using MYSQL_ROW = char**;
enum mysql_option {
    MYSQL_OPT_CONNECT_TIMEOUT, MYSQL_OPT_READ_TIMEOUT, MYSQL_OPT_WRITE_TIMEOUT,
    MYSQL_SET_CHARSET_NAME
};
extern "C" {
int mysql_library_init(int, char**, char**);
MYSQL* mysql_init(MYSQL*);
int mysql_options(MYSQL*, mysql_option, const void*);
MYSQL* mysql_real_connect(MYSQL*, const char*, const char*, const char*, const char*, unsigned int, const char*, unsigned long);
void mysql_close(MYSQL*);
int mysql_real_query(MYSQL*, const char*, unsigned long);
MYSQL_RES* mysql_store_result(MYSQL*);
void mysql_free_result(MYSQL_RES*);
MYSQL_ROW mysql_fetch_row(MYSQL_RES*);
unsigned long* mysql_fetch_lengths(MYSQL_RES*);
}
