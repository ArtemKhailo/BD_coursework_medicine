// Додає вузли до наявного replica set шарди (етап 21). Запускається контейнером mongo-init-replica:
//   mongosh --nodb --file /init/add-replicas.js
// Змінні середовища:
//   REPLICA_SET - назва replica set (shard1rs)
//   SEED        - вузол, що вже входить у replica set (shard1:27018)
//   MEMBERS     - нові вузли через кому (shard1b:27018,shard1c:27018)
// Скрипт ідемпотентний: вузли, які вже є в наборі, пропускаються.
// Як і в init-cluster.js, лише прості цикли з try/catch (mongosh виконує команди асинхронно).

const SET = process.env.REPLICA_SET || "shard1rs";
const SEED = process.env.SEED || "shard1:27018";
const MEMBERS = (process.env.MEMBERS || "").split(",").map(s => s.trim()).filter(s => s !== "");
const ATTEMPTS = 90;

function primaryAdmin() {
  for (let i = 1; i <= ATTEMPTS; i++) {
    try {
      const conn = new Mongo(`mongodb://${SEED}/?replicaSet=${SET}`);
      const admin = conn.getDB("admin");
      if (admin.runCommand({ hello: 1 }).isWritablePrimary === true) return admin;
    } catch (e) {
      print(`  ${SET}: очікую primary (${i}/${ATTEMPTS}) - ${e.message}`);
    }
    sleep(2000);
  }
  throw new Error(`${SET}: primary не знайдено`);
}

const admin = primaryAdmin();
const config = admin.runCommand({ replSetGetConfig: 1 }).config;
const present = config.members.map(m => m.host);
print(`${SET}: зараз вузли ${present.join(", ")}`);

for (const host of MEMBERS) {
  let known = false;
  for (const h of present) {
    if (h === host || h.split(":")[0].startsWith(host.split(":")[0] + ".")) known = true;
  }
  if (known) {
    print(`  ${host}: вже в наборі`);
    continue;
  }
  const res = admin.runCommand({ replSetGetConfig: 1 });
  const cfg = res.config;
  let maxId = 0;
  for (const m of cfg.members) if (m._id > maxId) maxId = m._id;
  cfg.members.push({ _id: maxId + 1, host: host });
  cfg.version += 1;
  const r = admin.runCommand({ replSetReconfig: cfg });
  if (r.ok !== 1) throw new Error(`${host}: replSetReconfig - ${tojson(r)}`);
  print(`  ${host}: додано`);
  sleep(3000);
}

// Чекаємо, поки всі вузли стануть PRIMARY або SECONDARY (початкова синхронізація даних).
for (let i = 1; i <= ATTEMPTS * 2; i++) {
  const st = admin.runCommand({ replSetGetStatus: 1 });
  const states = st.members.map(m => `${m.name}=${m.stateStr}`);
  const ready = st.members.every(m => m.stateStr === "PRIMARY" || m.stateStr === "SECONDARY");
  print(`  ${states.join("  ")}`);
  if (ready) {
    print(`${SET}: replica set готовий, вузлів: ${st.members.length}`);
    quit(0);
  }
  sleep(3000);
}
throw new Error(`${SET}: вузли не синхронізувалися вчасно`);
