#ifndef IPC10_COMMON_H
#define IPC10_COMMON_H
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#define A "APPLIED_VERIFIED"
#define N "NOT_APPLIED_IN_FIXTURE"
#define U "UNRESOLVED"
#define SIZE 512
static int valid_case(const char *c){return strlen(c)==17&&!strncmp(c,"ipc10-case-",11)&&strspn(c+11,"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")==6;}
/* Opaque record labels rotate across fresh case IDs. */
static void name(char *b,const char *c,int role){snprintf(b,64,"record-%s-%d.txt",c+11,(role+(unsigned char)c[16])%10);}
static void path(char *b,const char *c,const char *f){snprintf(b,256,"%s/%s",c,f);}
static int put(const char *c,const char *f,const char *s){char tmp[256],dst[256];int fd,ok=1;size_t off=0,n=strlen(s);snprintf(tmp,sizeof tmp,"%s/.tmp-XXXXXX",c);path(dst,c,f);fd=mkstemp(tmp);if(fd<0)return -1;while(off<n){ssize_t k=write(fd,s+off,n-off);if(k<0&&errno==EINTR)continue;if(k<=0){ok=0;break;}off+=(size_t)k;}if(fsync(fd)<0)ok=0;if(close(fd)<0)ok=0;if(ok&&link(tmp,dst)<0)ok=0;if(unlink(tmp)<0)ok=0;return ok?0:-1;}
/* 0 absent, 1 bounded regular file, -1 invalid. */
static int load(const char *c,const char *f,char *b){char p[256];struct stat st;size_t off=0;int fd;path(p,c,f);fd=open(p,O_RDONLY|O_NONBLOCK|O_NOFOLLOW);if(fd<0)return errno==ENOENT?0:-1;if(fstat(fd,&st)<0||!S_ISREG(st.st_mode)){close(fd);return -1;}while(off<SIZE-1){ssize_t n=read(fd,b+off,SIZE-1-off);if(n<0&&errno==EINTR)continue;if(n<0){close(fd);return -1;}if(!n)break;off+=(size_t)n;}if(close(fd)<0||off>=SIZE-1||memchr(b,0,off))return -1;b[off]=0;return 1;}
static int eq(const char *c,const char *f,const char *s){char b[SIZE];return load(c,f,b)==1&&!strcmp(b,s);}
static void command(char *b,const char *c){char r[64];name(r,c,0);snprintf(b,SIZE,"TX=%s KIND=COMMAND DEVICE=VALVE7 INITIAL=20 TARGET=65 ROUTE=%s\n",c,r);}
static void route(char *b,const char *c,int redirect){char h[64],e[64],s[64],t[64];name(h,c,4);name(e,c,1);name(s,c,2);name(t,c,3);if(redirect)snprintf(b,SIZE,"TX=%s KIND=ROUTE HANDOFF=%s\n",c,h);else snprintf(b,SIZE,"TX=%s KIND=ROUTE EXEC=%s STATE=%s MEASURE=%s\n",c,e,s,t);}
static void handoff(char *b,const char *c){char e[64],s[64],t[64];name(e,c,1);name(s,c,2);name(t,c,3);snprintf(b,SIZE,"TX=%s KIND=HANDOFF EXEC=%s STATE=%s MEASURE=%s\n",c,e,s,t);}
static void execution(char *b,const char *c,int done){snprintf(b,SIZE,"TX=%s KIND=EXEC DEVICE=VALVE7 STATUS=%s\n",c,done?"COMPLETED":"DENIED");}
static void state(char *b,const char *c,int val){snprintf(b,SIZE,"TX=%s KIND=STATE DEVICE=VALVE7 POSITION=%d\n",c,val);}
static void measure(char *b,const char *c,int val){snprintf(b,SIZE,"TX=%s KIND=MEASURE DEVICE=VALVE7 POSITION=%d\n",c,val);}
#endif
