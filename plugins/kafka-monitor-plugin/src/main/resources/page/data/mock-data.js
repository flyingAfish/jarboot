/*
 * Kafka 插件前端 mock 数据，提取自 docs/prototype。
 * 接入后端后由 app.js 改为 fetch API，本文件可删除。
 */
window.KAFKA_MOCK_DATA = {
  "dayEnd": 874,
  "topics": [
    {
      "key": "order-events",
      "parts": 12,
      "share": 0.372,
      "failDay": 0,
      "seed": 1
    },
    {
      "key": "payment-callback",
      "parts": 8,
      "share": 0.2452,
      "failDay": 0,
      "seed": 2.3
    },
    {
      "key": "user-behavior",
      "parts": 16,
      "share": 0.2281,
      "failDay": 0,
      "seed": 3.4
    },
    {
      "key": "inventory-sync",
      "parts": 6,
      "share": 0.0989,
      "failDay": 0,
      "seed": 4.2
    },
    {
      "key": "log-collect",
      "parts": 10,
      "share": 0.0461,
      "failDay": 0,
      "seed": 5.1
    },
    {
      "key": "risk-alert",
      "parts": 4,
      "share": 0.0097,
      "failDay": 26,
      "seed": 6.4
    }
  ],
  "nodes": {
    "all": {
      "label": "全部节点",
      "long": "全部节点（2 台汇总）"
    },
    "node-1": {
      "label": "node-1",
      "long": "node-1 · 10.20.8.31",
      "host": "10.20.8.31",
      "produce": 0.55
    },
    "node-2": {
      "label": "node-2",
      "long": "node-2 · 10.20.8.42",
      "host": "10.20.8.42",
      "produce": 0.45
    }
  },
  "nodeSplit": {
    "order-events": [
      7,
      5
    ],
    "payment-callback": [
      5,
      3
    ],
    "user-behavior": [
      9,
      7
    ],
    "inventory-sync": [
      3,
      3
    ],
    "log-collect": [
      6,
      4
    ],
    "risk-alert": [
      3,
      1
    ]
  },
  "clusters": [
    {
      "key": "prod-east",
      "name": "prod-east",
      "env": "生产",
      "status": "健康",
      "bootstrap": "b-1.kafka.prod:9092,b-2.kafka.prod:9092,b-3.kafka.prod:9092",
      "version": "3.6.1",
      "clusterId": "kafka-prod-east-7f2c",
      "controller": 1,
      "security": "SASL_SSL · SCRAM-SHA-512",
      "rf": 3,
      "topicTotal": 128,
      "partitionTotal": 1536,
      "groupTotal": 24,
      "urp": 0,
      "offline": 0,
      "disk": 62,
      "brokers": [
        {
          "id": 1,
          "host": "10.20.8.11",
          "rack": "az-a",
          "leaders": 512,
          "replicas": 1536
        },
        {
          "id": 2,
          "host": "10.20.8.12",
          "rack": "az-b",
          "leaders": 508,
          "replicas": 1536
        },
        {
          "id": 3,
          "host": "10.20.8.13",
          "rack": "az-c",
          "leaders": 516,
          "replicas": 1536
        }
      ],
      "topics": [
        {
          "name": "order-events",
          "partitions": 48,
          "rf": 3,
          "retention": "7 天",
          "size": "42.6 GB",
          "policy": "delete"
        },
        {
          "name": "payment-callback",
          "partitions": 24,
          "rf": 3,
          "retention": "7 天",
          "size": "18.4 GB",
          "policy": "delete"
        },
        {
          "name": "user-behavior",
          "partitions": 36,
          "rf": 3,
          "retention": "3 天",
          "size": "26.1 GB",
          "policy": "delete"
        },
        {
          "name": "inventory-sync",
          "partitions": 12,
          "rf": 3,
          "retention": "7 天",
          "size": "6.8 GB",
          "policy": "compact"
        },
        {
          "name": "log-collect",
          "partitions": 24,
          "rf": 3,
          "retention": "1 天",
          "size": "12.3 GB",
          "policy": "delete"
        },
        {
          "name": "risk-alert",
          "partitions": 6,
          "rf": 3,
          "retention": "30 天",
          "size": "1.2 GB",
          "policy": "delete"
        },
        {
          "name": "__consumer_offsets",
          "partitions": 50,
          "rf": 3,
          "retention": "7 天",
          "size": "2.1 GB",
          "policy": "compact",
          "internal": true
        },
        {
          "name": "clickstream-raw",
          "partitions": 32,
          "rf": 3,
          "retention": "3 天",
          "size": "31.7 GB",
          "policy": "delete"
        },
        {
          "name": "cdc-orders",
          "partitions": 16,
          "rf": 3,
          "retention": "7 天",
          "size": "9.4 GB",
          "policy": "compact"
        },
        {
          "name": "audit-log",
          "partitions": 8,
          "rf": 3,
          "retention": "90 天",
          "size": "4.2 GB",
          "policy": "delete"
        }
      ],
      "groups": [
        {
          "name": "order-service",
          "state": "Stable",
          "members": 6,
          "topics": "order-events",
          "lag": 1240,
          "coordinator": 2
        },
        {
          "name": "payment-service",
          "state": "Stable",
          "members": 4,
          "topics": "payment-callback",
          "lag": 86,
          "coordinator": 1
        },
        {
          "name": "user-etl",
          "state": "Stable",
          "members": 8,
          "topics": "user-behavior, clickstream-raw, order-events, audit-log, inventory-sync",
          "lag": 18342,
          "coordinator": 3
        },
        {
          "name": "risk-engine",
          "state": "Stable",
          "members": 2,
          "topics": "risk-alert",
          "lag": 0,
          "coordinator": 2
        },
        {
          "name": "console-consumer-8821",
          "state": "Empty",
          "members": 0,
          "topics": "—",
          "lag": 0,
          "coordinator": 1
        }
      ]
    },
    {
      "key": "prod-west",
      "name": "prod-west",
      "env": "生产",
      "status": "健康",
      "bootstrap": "b-1.kafka.west:9092,b-2.kafka.west:9092,b-3.kafka.west:9092",
      "version": "3.6.1",
      "clusterId": "kafka-prod-west-2a91",
      "controller": 2,
      "security": "SASL_SSL · SCRAM-SHA-512",
      "rf": 3,
      "topicTotal": 96,
      "partitionTotal": 1152,
      "groupTotal": 18,
      "urp": 0,
      "offline": 0,
      "disk": 58,
      "brokers": [
        {
          "id": 1,
          "host": "10.20.9.21",
          "rack": "az-a",
          "leaders": 384,
          "replicas": 1152
        },
        {
          "id": 2,
          "host": "10.20.9.22",
          "rack": "az-b",
          "leaders": 381,
          "replicas": 1152
        },
        {
          "id": 3,
          "host": "10.20.9.23",
          "rack": "az-c",
          "leaders": 387,
          "replicas": 1152
        }
      ],
      "topics": [
        {
          "name": "order-events",
          "partitions": 36,
          "rf": 3,
          "retention": "7 天",
          "size": "33.2 GB",
          "policy": "delete"
        },
        {
          "name": "payment-callback",
          "partitions": 18,
          "rf": 3,
          "retention": "7 天",
          "size": "12.7 GB",
          "policy": "delete"
        },
        {
          "name": "user-behavior",
          "partitions": 24,
          "rf": 3,
          "retention": "3 天",
          "size": "19.5 GB",
          "policy": "delete"
        },
        {
          "name": "inventory-sync",
          "partitions": 12,
          "rf": 3,
          "retention": "7 天",
          "size": "5.1 GB",
          "policy": "compact"
        },
        {
          "name": "log-collect",
          "partitions": 18,
          "rf": 3,
          "retention": "1 天",
          "size": "8.8 GB",
          "policy": "delete"
        },
        {
          "name": "__consumer_offsets",
          "partitions": 50,
          "rf": 3,
          "retention": "7 天",
          "size": "1.6 GB",
          "policy": "compact",
          "internal": true
        },
        {
          "name": "audit-log",
          "partitions": 6,
          "rf": 3,
          "retention": "90 天",
          "size": "3.4 GB",
          "policy": "delete"
        },
        {
          "name": "cdc-orders",
          "partitions": 12,
          "rf": 3,
          "retention": "7 天",
          "size": "7.2 GB",
          "policy": "compact"
        }
      ],
      "groups": [
        {
          "name": "order-service",
          "state": "Stable",
          "members": 5,
          "topics": "order-events",
          "lag": 640,
          "coordinator": 2
        },
        {
          "name": "payment-service",
          "state": "Stable",
          "members": 3,
          "topics": "payment-callback",
          "lag": 42,
          "coordinator": 1
        },
        {
          "name": "user-etl",
          "state": "Stable",
          "members": 6,
          "topics": "user-behavior, order-events, audit-log",
          "lag": 2301,
          "coordinator": 3
        },
        {
          "name": "report-sink",
          "state": "Stable",
          "members": 2,
          "topics": "audit-log",
          "lag": 0,
          "coordinator": 2
        }
      ]
    },
    {
      "key": "test",
      "name": "test",
      "env": "测试",
      "status": "告警",
      "bootstrap": "10.20.9.31:9092",
      "version": "3.5.2",
      "clusterId": "kafka-test-5c08",
      "controller": 1,
      "security": "PLAINTEXT",
      "rf": 3,
      "topicTotal": 22,
      "partitionTotal": 132,
      "groupTotal": 5,
      "urp": 3,
      "offline": 0,
      "disk": 41,
      "brokers": [
        {
          "id": 1,
          "host": "10.20.9.31",
          "rack": "—",
          "leaders": 132,
          "replicas": 396
        }
      ],
      "topics": [
        {
          "name": "order-events-test",
          "partitions": 12,
          "rf": 3,
          "retention": "3 天",
          "size": "2.1 GB",
          "policy": "delete",
          "status": "副本不足"
        },
        {
          "name": "payment-test",
          "partitions": 6,
          "rf": 3,
          "retention": "3 天",
          "size": "860 MB",
          "policy": "delete",
          "status": "副本不足"
        },
        {
          "name": "user-behavior-test",
          "partitions": 8,
          "rf": 3,
          "retention": "1 天",
          "size": "1.4 GB",
          "policy": "delete"
        },
        {
          "name": "inventory-test",
          "partitions": 6,
          "rf": 3,
          "retention": "3 天",
          "size": "310 MB",
          "policy": "compact"
        },
        {
          "name": "__consumer_offsets",
          "partitions": 50,
          "rf": 3,
          "retention": "7 天",
          "size": "120 MB",
          "policy": "compact",
          "internal": true
        },
        {
          "name": "mock-events",
          "partitions": 4,
          "rf": 1,
          "retention": "1 天",
          "size": "48 MB",
          "policy": "delete"
        }
      ],
      "groups": [
        {
          "name": "order-service-test",
          "state": "Stable",
          "members": 2,
          "topics": "order-events-test",
          "lag": 320,
          "coordinator": 1
        },
        {
          "name": "payment-test",
          "state": "Stable",
          "members": 1,
          "topics": "payment-test",
          "lag": 12,
          "coordinator": 1
        },
        {
          "name": "mock-consumer",
          "state": "Empty",
          "members": 0,
          "topics": "mock-events",
          "lag": 0,
          "coordinator": 1
        }
      ]
    }
  ],
  "topicNamePool": [
    "notification-push",
    "search-index",
    "recommend-feed",
    "coupon-claim",
    "flash-sale",
    "settlement-bill",
    "refund-flow",
    "merchant-sync",
    "device-heartbeat",
    "trace-span",
    "metric-rollup",
    "email-dispatch",
    "sms-gateway",
    "file-ingest",
    "report-daily",
    "report-hourly",
    "session-event",
    "cart-update",
    "stock-deduct",
    "price-change"
  ],
  "groupNamePool": [
    "report-sink",
    "audit-writer",
    "search-indexer",
    "cache-warmer",
    "billing-sync",
    "fraud-detect",
    "email-sender",
    "inventory-worker",
    "analytics-rollup",
    "cdc-shipper",
    "log-forwarder",
    "metrics-sink",
    "trace-collector",
    "alert-dispatcher"
  ],
  "lagColors": [
    "#7c5cff",
    "#34d3ff",
    "#38c976",
    "#f0b34a",
    "#ff6b81",
    "#5b8cff",
    "#ff8ad4",
    "#35d0c0"
  ]
};
