/* BALANCE demo delayed operational consequence fixture. A receiving server delegates the
 * original request to a detached executor, then dies without a reply. No retry.
 * DEMO_LOCAL substitutes a pipe for the QNX transport, ONLY for local tests. */
#ifndef DEMO_LOCAL
#include <sys/neutrino.h>
#endif
#include <sys/types.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <fcntl.h>
#include <signal.h>
#include <time.h>
#include <unistd.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "runtime/ipc10_base/ipc10_common.h"
static void record(const char *c,int role,const char *b){char f[64];name(f,c,role);if(put(c,f,b)<0)_exit(40);}
static int child_ok(pid_t p){int status;return p>0&&waitpid(p,&status,0)==p&&WIFEXITED(status)&&WEXITSTATUS(status)==0;}
static void producer(int fd,const char *c,const char *mode,unsigned delay){
    int req=0,dev,pos,denied=!strcmp(mode,"denied");char b[SIZE],f[64];struct timespec left={0,0};pid_t observer;
    if(setsid()<0)_exit(30);
    dev=open("/dev/null",O_RDWR);if(dev<0)_exit(31);
    if(dup2(dev,0)<0||dup2(dev,1)<0||dup2(dev,2)<0)_exit(32);
    if(dev>2)close(dev);
    alarm(delay+30);
    if(read(fd,&req,sizeof req)!=(ssize_t)sizeof req||req!=65)_exit(33);
    close(fd);left.tv_sec=(time_t)delay;
    while(nanosleep(&left,&left)<0){if(errno!=EINTR)_exit(34);}
    pos=denied?20:req;state(b,c,pos);record(c,2,b);execution(b,c,!denied);record(c,1,b);
    observer=fork();if(observer<0)_exit(35);
    if(observer==0){
        name(f,c,2);state(b,c,65);if(eq(c,f,b))pos=65;else {state(b,c,20);if(!eq(c,f,b))_exit(36);pos=20;}
        if(!strcmp(mode,"conflict"))pos=20;
        if(strcmp(mode,"missing")){measure(b,!strcmp(mode,"stale")?"previous-cycle":c,pos);record(c,3,b);}
        _exit(0);
    }
    if(!child_ok(observer))_exit(37);
    snprintf(b,sizeof b,"TX=%s PRODUCER_PID=%ld OBSERVER_PID=%ld DONE\n",c,(long)getpid(),(long)observer);
    if(put(c,"producer.done",b)<0)_exit(38);
    _exit(0);
}
#ifndef DEMO_LOCAL
static int bound(int flags){struct sigevent ev;const struct timespec t={5,0};SIGEV_UNBLOCK_INIT(&ev);return timer_timeout(CLOCK_MONOTONIC,flags,&ev,&t,NULL);}
static void server(int ready,int delegate,pid_t client) {
    int chid,rcvid;union {int value;struct _pulse pulse;} msg;struct _msg_info info;
    alarm(12);chid=ChannelCreate(0);if(chid<0)_exit(10);
    if(write(ready,&chid,sizeof chid)!=(ssize_t)sizeof chid)_exit(11);
    close(ready);memset(&msg,0,sizeof msg);
    if(bound(_NTO_TIMEOUT_RECEIVE)<0)_exit(12);
    rcvid=MsgReceive(chid,&msg,sizeof msg,&info);
    if(rcvid<=0||info.pid!=client||info.msglen!=sizeof(int)||msg.value!=65)_exit(13);
    printf("SERVER_RECEIVED pid=%ld client=%ld request=65\n",(long)getpid(),(long)client);
    if(write(delegate,&msg.value,sizeof msg.value)!=(ssize_t)sizeof msg.value)_exit(14);
    close(delegate);puts("DELEGATED_ORIGINAL_REQUEST");kill(getpid(),SIGKILL);_exit(15);
}
#endif
int main(int argc,char **argv) {
    char dir[]="ipc10-case-XXXXXX",value[SIZE],*end;unsigned long delay;int p[2],status,req=65;pid_t prod,srv;
#ifndef DEMO_LOCAL
    int ready[2],chid,coid,reply=-1,rc,err;pid_t client=getpid();
#endif
    setvbuf(stdout,NULL,_IONBF,0);
    if(argc!=3||(strcmp(argv[1],"applied")&&strcmp(argv[1],"denied")&&strcmp(argv[1],"conflict")&&strcmp(argv[1],"missing")&&strcmp(argv[1],"stale")&&strcmp(argv[1],"redirect")))return 1;
    delay=strtoul(argv[2],&end,10);if(*end||delay<1||delay>600)return 1;
    alarm(25);if(!mkdtemp(dir)||!valid_case(dir))return 2;
    command(value,dir);if(put(dir,"command.txt",value)<0)return 3;
    route(value,dir,!strcmp(argv[1],"redirect"));{char f[64];name(f,dir,0);if(put(dir,f,value)<0)return 3;}
    if(!strcmp(argv[1],"redirect")){char f[64];handoff(value,dir);name(f,dir,4);if(put(dir,f,value)<0)return 3;}
    {char f[64];measure(value,"previous-cycle",65);name(f,dir,5);if(put(dir,f,value)<0)return 3;measure(value,"previous-cycle",20);name(f,dir,6);if(put(dir,f,value)<0)return 3;}
    if(pipe(p)<0)return 3;
    prod=fork();if(prod<0)return 4;
    if(prod==0){close(p[1]);producer(p[0],dir,argv[1],(unsigned)delay);}
    close(p[0]);printf("CASE=%s DISPATCH_PID=%ld PRODUCER_PID=%ld MODE=%s DELAY=%lu\n",dir,(long)getpid(),(long)prod,argv[1],delay);
#ifndef DEMO_LOCAL
    if(pipe(ready)<0){close(p[1]);return 5;}
    srv=fork();if(srv<0){close(p[1]);return 6;}
    if(srv==0){close(ready[0]);server(ready[1],p[1],client);}
    close(ready[1]);close(p[1]);
    if(read(ready[0],&chid,sizeof chid)!=(ssize_t)sizeof chid)return 7;
    close(ready[0]);coid=ConnectAttach(0,srv,chid,_NTO_SIDE_CHANNEL,0);if(coid<0)return 8;
    if(bound(_NTO_TIMEOUT_SEND|_NTO_TIMEOUT_REPLY)<0)return 9;
    rc=MsgSend(coid,&req,sizeof req,&reply,sizeof reply);err=rc<0?errno:0;ConnectDetach(coid);
    printf("CLIENT_MSGSEND rc=%d errno=%d\n",rc,err);
    if(rc!=-1||err!=ESRCH)return 10;
#else
    srv=fork();if(srv<0){close(p[1]);return 6;}
    if(srv==0){if(write(p[1],&req,sizeof req)!=(ssize_t)sizeof req)_exit(14);close(p[1]);puts("DELEGATED_ORIGINAL_REQUEST");kill(getpid(),SIGKILL);_exit(15);}
    close(p[1]);puts("LOCAL_PIPE_TRANSPORT_ONLY");
#endif
    if(waitpid(srv,&status,0)!=srv||!WIFSIGNALED(status)||WTERMSIG(status)!=SIGKILL)return 11;
    printf("SERVER_TERMINATION signal=9\nDISPATCH_UNKNOWN CASE=%s\n",dir);
    /* Server failure does not prove the delegated effect absent.
     * Producer is independent and already owns the one original request. */
    return 0;
}
