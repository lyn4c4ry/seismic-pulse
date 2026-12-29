import os, sys
sys.path.insert(0, os.path.abspath("producers"))
kind = sys.argv[1]
topic = sys.argv[2]
if kind == "create_topics":
    from confluent_kafka.admin import AdminClient, NewTopic
    adm = AdminClient({"bootstrap.servers": topic})
    existing = set(adm.list_topics(timeout=15).topics.keys())
    to_create = []
    for sp in sys.argv[3:]:
        name, parts = sp.split(":")
        if name not in existing:
            to_create.append(NewTopic(name, num_partitions=int(parts), replication_factor=1, config={"retention.ms": "-1"}))
    if to_create:
        for t, fut in adm.create_topics(to_create).items():
            try:
                fut.result()
                print(f"[topic] created {t}")
            except Exception as e:
                print(f"[topic] {t}: {e}")
    sys.exit(0)

sys.argv = [sys.argv[0]] + sys.argv[3:]
if kind == "waveform":
    import waveform_producer as mod
else:
    import catalog_producer as mod
mod.TOPIC = topic
mod.main()