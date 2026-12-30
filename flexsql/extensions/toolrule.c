/* The flex tool's rule where no kernel can hold it (Windows): SQLite itself refuses what would write a file that is
** not already there, or run a program. Loaded ahead of the caller's SQL; the caller cannot take it off, since that
** takes a dot command and the launcher lets none through.
**
** Refused: ATTACH and VACUUM INTO of anything but a database that is already there (and of a name worked out
** while running, which cannot be checked), writefile(), edit(), load_extension(), fts3_tokenizer(), and zipfile tables.
*/
#include <string.h>
#include <stdio.h>
#include <sqlite3ext.h>
SQLITE_EXTENSION_INIT1

#ifdef _WIN32
#include <windows.h>
static FILE *opened(const char *name){
  wchar_t wide[4096];
  if( !MultiByteToWideChar(CP_UTF8, 0, name, -1, wide, 4096) ) return 0;
  return _wfopen(wide, L"rb");
}
#else
static FILE *opened(const char *name){ return fopen(name, "rb"); }
#endif

/* A database that is already there: the file begins with SQLite's own header. An empty file is not one, since
** attaching or vacuuming into it would write it. */
static int a_database(const char *name){
  unsigned char head[16];
  FILE *file = opened(name);
  size_t read;
  if( !file ) return 0;
  read = fread(head, 1, sizeof(head), file);
  fclose(file);
  return read==sizeof(head) && memcmp(head, "SQLite format 3", 16)==0;
}

/* The file a name stands for: a plain path, or the path inside a file: address. Nothing in an address makes it
** exempt: the path it names must be a database that is there. */
static int there(const char *name){
  char path[4096];
  size_t n = 0;
  if( name==0 ) return 0;                          /* an expression: cannot be checked */
  if( name[0]==0 || strcmp(name, ":memory:")==0 ) return 1;
  if( strncmp(name, "file:", 5)!=0 ) return a_database(name);
  name += 5;
  if( name[0]=='/' && name[1]=='/' ){              /* file://host/path */
    name = strchr(name+2, '/');
    if( !name ) return 0;
  }
  while( *name && *name!='?' && *name!='#' && n<sizeof(path)-1 ){
    unsigned int byte;
    if( *name=='%' && sscanf(name+1, "%2x", &byte)==1 ){ path[n++] = (char)byte; name += 3; }
    else path[n++] = *name++;
  }
  path[n] = 0;
#ifdef _WIN32
  if( path[0]=='/' && path[1] && path[2]==':' ) return a_database(path+1);   /* /C:/... */
#endif
  return a_database(path);
}

static int rule(void *unused, int action, const char *a, const char *b, const char *c, const char *d){
  (void)unused; (void)c; (void)d;
  if( action==SQLITE_ATTACH ) return there(a) ? SQLITE_OK : SQLITE_DENY;
  if( action==SQLITE_FUNCTION && b ){
    static const char *const refused[] = {"writefile", "edit", "load_extension", "fts3_tokenizer"};
    for(unsigned i=0; i<sizeof(refused)/sizeof(*refused); i++){
      if( sqlite3_stricmp(b, refused[i])==0 ) return SQLITE_DENY;
    }
  }
  if( action==SQLITE_CREATE_VTABLE && b && sqlite3_stricmp(b, "zipfile")==0 ) return SQLITE_DENY;
  return SQLITE_OK;
}

#ifdef _WIN32
__declspec(dllexport)
#endif
int sqlite3_toolrule_init(sqlite3 *db, char **error, const sqlite3_api_routines *pApi){
  SQLITE_EXTENSION_INIT2(pApi);
  (void)error;
  return sqlite3_set_authorizer(db, rule, 0);
}
