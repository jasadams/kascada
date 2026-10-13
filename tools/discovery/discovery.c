/* Real pinned librdkafka metadata API; no produce/fetch/group claims. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "rdkafka.h"
int main(int argc, char **argv) {
    if (argc != 4 || strcmp(rd_kafka_version_str(), "2.12.1")) return 2;
    rd_kafka_conf_t *config = rd_kafka_conf_new();
    char error[512];
    if (rd_kafka_conf_set(config, "bootstrap.servers", argv[1], error, sizeof(error)) != RD_KAFKA_CONF_OK) return 3;
    rd_kafka_t *client = rd_kafka_new(RD_KAFKA_PRODUCER, config, error, sizeof(error));
    if (!client) { fprintf(stderr,"%s\n",error); return 4; }
    const struct rd_kafka_metadata *metadata = NULL;
    rd_kafka_resp_err_t result = rd_kafka_metadata(client, 1, NULL, &metadata, 10000);
    if (result) { fprintf(stderr,"%s\n",rd_kafka_err2str(result)); rd_kafka_destroy(client); return 5; }
    int found = 0;
    if (metadata->broker_cnt != 1 || metadata->brokers[0].id != 9 || metadata->brokers[0].port != atoi(argv[2]) || strcmp(metadata->brokers[0].host,argv[3])) return 6;
    for (int topic = 0; topic < metadata->topic_cnt; topic++) {
        const struct rd_kafka_metadata_topic *t = &metadata->topics[topic];
        if (strcmp(t->topic,"discovery-events")) continue;
        found = 1;
        if (t->err || t->partition_cnt != 2) return 7;
        for (int partition = 0; partition < t->partition_cnt; partition++) {
            const struct rd_kafka_metadata_partition *p = &t->partitions[partition];
            if (p->err || p->id != partition || p->leader != 9 || p->replica_cnt != 1 || p->isr_cnt != 1) return 8;
        }
    }
    rd_kafka_metadata_destroy(metadata); rd_kafka_destroy(client);
    if (!found || rd_kafka_wait_destroyed(10000)) return 9;
    printf("librdkafka 2.12.1 discovery passed %s\n",argv[1]); return 0;
}
