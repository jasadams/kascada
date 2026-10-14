/* Real pinned librdkafka2.12.1; intermediate non-idempotent fixture only. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "rdkafka.h"
static int failed;
static void conf(rd_kafka_conf_t *c,const char *k,const char *v){char e[512];if(rd_kafka_conf_set(c,k,v,e,sizeof(e))!=RD_KAFKA_CONF_OK){fprintf(stderr,"%s\n",e);exit(2);}}
static void delivered(rd_kafka_t *rk,const rd_kafka_message_t *m,void *opaque){(void)rk;(void)opaque;if(m->err){fprintf(stderr,"%s\n",rd_kafka_err2str(m->err));failed=1;return;}printf("ACK {\"partition\":%d,\"offset\":%lld,\"record\":%d}\n",m->partition,(long long)m->offset,(int)(size_t)m->_private);fflush(stdout);}
int main(int argc,char **argv){
 if(argc!=4||strcmp(rd_kafka_version_str(),"2.12.1"))return 2;
 rd_kafka_conf_t *c=rd_kafka_conf_new();conf(c,"bootstrap.servers",argv[1]);conf(c,"compression.type",argv[2]);conf(c,"acks",argv[3]);conf(c,"enable.idempotence","false");conf(c,"linger.ms","200");conf(c,"message.timeout.ms","10000");conf(c,"request.timeout.ms","5000");conf(c,"message.send.max.retries","0");
 rd_kafka_conf_set_dr_msg_cb(c,delivered);char err[512];rd_kafka_t *rk=rd_kafka_new(RD_KAFKA_PRODUCER,c,err,sizeof(err));if(!rk){fprintf(stderr,"%s\n",err);return 3;}
 char large[2048]={0};
 for(int partition=0;partition<2;partition++)for(int i=0;i<3;i++){
  const void *key=i==1?NULL:(i==0?"key":"");size_t keylen=i==0?3:0;
  const void *value=i==1?NULL:(i==0?"first":large);size_t len=i==0?5:(i==1?0:sizeof(large));
  rd_kafka_resp_err_t e=rd_kafka_producev(rk,RD_KAFKA_V_TOPIC("produce-events"),RD_KAFKA_V_PARTITION(partition),RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),RD_KAFKA_V_KEY((void*)key,keylen),RD_KAFKA_V_VALUE((void*)value,len),RD_KAFKA_V_TIMESTAMP(i==0?1000:(i==1?995:1010)),RD_KAFKA_V_HEADER("dup",NULL,0),RD_KAFKA_V_HEADER("dup","",0),RD_KAFKA_V_OPAQUE((void*)(size_t)i),RD_KAFKA_V_END);
  if(e){fprintf(stderr,"%s\n",rd_kafka_err2str(e));return 4;}
 }
 rd_kafka_resp_err_t e=rd_kafka_flush(rk,15000);rd_kafka_destroy(rk);if(e||failed||rd_kafka_wait_destroyed(10000))return 5;return 0;
}
