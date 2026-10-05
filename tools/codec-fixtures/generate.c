/* Independent librdkafka 2.12.1 producer. The loopback Python peer captures wire
 * bytes; its synthetic replies are fixture generation, not broker evidence. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "rdkafka.h"
static void conf(rd_kafka_conf_t *c,const char *k,const char *v){char err[512];if(rd_kafka_conf_set(c,k,v,err,sizeof(err))!=RD_KAFKA_CONF_OK){fprintf(stderr,"%s\n",err);exit(1);}}
int main(int argc,char **argv){
 if(argc!=3)return 2;
 rd_kafka_conf_t *c=rd_kafka_conf_new();
 conf(c,"bootstrap.servers",argv[1]);conf(c,"compression.type",argv[2]);
 conf(c,"api.version.request","false");conf(c,"broker.version.fallback","0.11.0");
 conf(c,"linger.ms","200");conf(c,"batch.num.messages","100");conf(c,"log_level","0");
 char err[512];rd_kafka_t *rk=rd_kafka_new(RD_KAFKA_PRODUCER,c,err,sizeof(err));
 if(!rk){fprintf(stderr,"%s\n",err);return 1;}
 printf("%s\n",rd_kafka_version_str());fflush(stdout);
 char large[2048]={0};
 for(int i=0;i<3;i++){
  const void *key=i==1?NULL:(i==0?"key":"");size_t keylen=i==0?3:0;
  const void *value=i==1?NULL:(i==0?"first":large);size_t len=i==0?5:(i==1?0:sizeof(large));
  rd_kafka_resp_err_t e=rd_kafka_producev(rk,RD_KAFKA_V_TOPIC("fixture"),RD_KAFKA_V_PARTITION(0),RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),RD_KAFKA_V_KEY((void *)key,keylen),RD_KAFKA_V_VALUE((void *)value,len),RD_KAFKA_V_TIMESTAMP(i==0?1000:(i==1?995:1010)),RD_KAFKA_V_HEADER("dup",NULL,0),RD_KAFKA_V_HEADER("dup","",0),RD_KAFKA_V_END);
  if(e){fprintf(stderr,"%s\n",rd_kafka_err2str(e));return 1;}
 }
 rd_kafka_resp_err_t e=rd_kafka_flush(rk,10000);rd_kafka_destroy(rk);
 if(e){fprintf(stderr,"%s\n",rd_kafka_err2str(e));return 1;}return 0;
}
