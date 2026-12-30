"use strict";
/* Ejemplos ejecutables de la interfaz.
 *
 * Cada ejemplo usa sólo la API pública del clúster (la misma que la consola), comprueba
 * el resultado y al final deshace los fallos que provocó, también si falla o se detiene.
 * Se carga después del script de ui.html y usa sus utilidades ($, esc, api, jget, jpost, nodeProc...).
 */
const EJ_BUCKET = "ejemplos";
const ejNodos = st => st ? st.nodes.filter(n => n.membership === "ACTIVE" && n.health === "HEALTHY" && n.reachable) : [];
const ejUrl = n => n.public_url || n.url;
const ejEspera = ms => new Promise(r => setTimeout(r, ms));
const ejIguales = (a, b) => a.length === b.length && a.every((v, i) => v === b[i]);
class EjDetenido extends Error {}

/** Lo que tiene a mano cada ejemplo: peticiones, esperas, comprobaciones y limpieza. */
class EjContexto {
  constructor(st) { this.st = st; this.s = st.settings; this.parar = false; this.limpieza = []; this.limpiando = false; }
  linea(tipo, texto) {
    const li = document.createElement("li");
    const pinta = (t, m) => { li.className = "ej-" + t; li.textContent = {ok: "✔ ", bad: "✖ ", info: "ℹ ", wait: "⏳ ", paso: ""}[t] + m; };
    pinta(tipo, texto); const log = $("#ej-log"); log.append(li); log.scrollTop = log.scrollHeight;
    return pinta;
  }
  sigue() { if (this.parar && !this.limpiando) throw new EjDetenido("Detenido por ti"); }
  paso(texto) { this.sigue(); this.linea("paso", texto); }
  info(texto) { this.linea("info", texto); }
  comprueba(cond, bien, mal) { if (!cond) throw new Error(mal || `No se cumplió: ${bien}`); this.linea("ok", bien); }
  alFinal(texto, fn) { this.limpieza.push([texto, fn]); }

  async nodos() { return ejNodos(await jget("/cluster/status?limit=1", 15000)); }
  async put(clave, cuerpo, via = null) {
    this.sigue();
    const t0 = performance.now();
    const r = await api(objPath(EJ_BUCKET, clave), {method: "PUT", body: cuerpo, headers: {"Content-Type": "text/plain; charset=utf-8"}}, via);
    return {ok: r.ok, status: r.status, d: await r.json().catch(() => ({})), ms: Math.round(performance.now() - t0)};
  }
  async get(clave, via = null) {
    this.sigue();
    const t0 = performance.now();
    const r = await api(objPath(EJ_BUCKET, clave), {}, via);
    const bytes = new Uint8Array(await r.arrayBuffer());
    return {ok: r.ok, status: r.status, bytes, texto: new TextDecoder().decode(bytes), ms: Math.round(performance.now() - t0),
      coordina: r.headers.get("x-coordinator"), sirve: r.headers.get("x-served-by"), intentos: r.headers.get("x-read-attempts")};
  }
  async sube(clave, cuerpo, via = null) {
    const r = await this.put(clave, cuerpo, via);
    this.comprueba(r.ok, `PUT ${clave} → ${r.status} · coordinó ${r.d.coordinator} · copias en ${(r.d.replicas || []).join(", ")}`,
      `PUT ${clave} → HTTP ${r.status}: ${r.d.error || ""}`);
    return r;
  }
  /** Escribe y, si aún no se ha detectado la caída (503), repite. Dice cuántas veces rechazó. */
  async subeInsistiendo(clave, cuerpo) {
    let rechazos = 0, r;
    await this.hasta(`escribir ${clave}`, async () => { r = await this.put(clave, cuerpo); if (!r.ok) rechazos++; return r.ok; }, 60, true);
    this.linea("ok", `PUT ${clave} → ${r.status} con copias en ${r.d.replicas.join(", ")}` +
      (rechazos ? ` (antes, ${rechazos} rechazo(s) 503 mientras se detectaba la caída)` : ""));
  }
  async lee(clave, esperado, via = null) {
    const r = await this.get(clave, via);
    this.comprueba(r.ok && r.texto === esperado, `GET ${clave} correcto · coordinó ${r.coordina} · datos de ${r.sirve}`,
      `GET ${clave} → HTTP ${r.status}, contenido ${r.ok ? "distinto del esperado" : "no disponible"}`);
    return r;
  }
  /** Espera a que fn() sea verdadera; los errores pasajeros de red no cortan la espera. */
  async hasta(texto, fn, limite = 60, callado = false) {
    const t0 = Date.now(), pinta = callado ? () => {} : this.linea("wait", texto + "…");
    let ultimo = "";
    while ((Date.now() - t0) / 1000 < limite) {
      this.sigue();
      try { if (await fn()) { pinta("ok", `${texto} (${Math.round((Date.now() - t0) / 1000)} s)`); return; } ultimo = ""; }
      catch (e) { if (e instanceof EjDetenido) throw e; ultimo = e.message; }
      pinta("wait", `${texto}… ${Math.round((Date.now() - t0) / 1000)} s`);
      await ejEspera(800);
    }
    pinta("bad", `${texto}: no ocurrió en ${limite} s`);
    throw new Error(`Se agotó el tiempo esperando: ${texto}${ultimo ? ` (${ultimo})` : ""}`);
  }
  converge(limite = 120) {
    return this.hasta(`Todos los objetos con sus ${this.s.replication_factor} copias en su sitio`, async () => (await jget("/cluster/check", 15000)).converged, limite);
  }
  sanos(ids, limite = 60) {
    return this.hasta(`${ids.join(", ")} en estado HEALTHY`, async () => { const v = (await this.nodos()).map(n => n.node_id); return ids.every(i => v.includes(i)); }, limite);
  }
  caidos(ids) {
    return this.hasta(`El nodo conectado ve ${ids.join(", ")} como DOWN`, async () => {
      const st = await jget("/cluster/status?limit=1", 15000);
      return ids.every(i => st.nodes.find(n => n.node_id === i).health === "DOWN");
    }, 60);
  }
  /** Mata nodos a la vez y deja anotado que hay que volver a arrancarlos. */
  async mata(ids) {
    this.sigue();
    this.pendientes = new Set(ids);
    this.alFinal(null, async () => { if (this.pendientes.size) await this.arranca([...this.pendientes]); });
    await Promise.all(ids.map(i => nodeProc(i, "kill", ids)));
    this.linea("ok", `Matado${ids.length > 1 ? "s a la vez" : ""}: ${ids.join(" y ")} (como un corte de luz)`);
  }
  async arranca(ids) {
    await Promise.all(ids.map(async i => { await nodeProc(i, "start", ids); this.pendientes.delete(i); }));
    this.linea("ok", `Arrancado${ids.length > 1 ? "s" : ""} de nuevo: ${ids.join(" y ")}`);
  }
  curaAlFinal() { this.alFinal("Red curada en todos los nodos", () => jpost("/cluster/heal")); }
  /** Espera a que cada nodo de un grupo vea caídos a todos los del otro. */
  async separados(a, b) {
    const ve = async (n, otros) => {
      const r = await api("/cluster/nodes", {timeout: 8000}, ejUrl(n)), m = (await r.json()).nodes;
      return otros.every(o => m.find(x => x.node_id === o.node_id).health === "DOWN");
    };
    await this.hasta("Cada lado da por caído al otro", async () =>
      (await Promise.all([...a.map(n => ve(n, b)), ...b.map(n => ve(n, a))])).every(Boolean), 60);
  }
}

const ejFaltan = (st, min) => ejNodos(st).length < min ? `Hacen falta ${min} nodos sanos y hay ${ejNodos(st).length}. Pulsa “＋ Añadir nodo”.` : "";
const ejAdmin = () => config && config.node_admin ? "" : "Este clúster no permite parar ni crear nodos desde la interfaz (arráncalo con ./boveda up o ./boveda local up).";
const ejIds = nodos => nodos.map(n => n.node_id).join(", ");

const EJEMPLOS = [
  {
    id: "basicas", icono: "📦", titulo: "Operaciones básicas",
    demuestra: "El contrato del servicio: PUT, HEAD, GET, LIST y DELETE sobre un objeto.",
    pasos: ["Sube un objeto y mira en qué nodos queda", "Lee sus metadatos, su contenido y el listado", "Lo borra y comprueba que ya no está"],
    esperado: "Cada operación responde bien y, tras el DELETE, el GET devuelve 404.",
    consola: "./boveda put --text hola saludo.txt\n./boveda head saludo.txt\n./boveda get saludo.txt\n./boveda ls\n./boveda rm saludo.txt",
    requisito: st => ejFaltan(st, st.settings.write_quorum),
    async run(x) {
      x.paso("Subir"); await x.sube("saludo.txt", "hola desde la interfaz");
      x.paso("Consultar");
      const h = await api(objPath(EJ_BUCKET, "saludo.txt"), {method: "HEAD"});
      x.comprueba(h.ok, `HEAD → ${h.status} · versión ${h.headers.get("x-object-version")}`);
      await x.lee("saludo.txt", "hola desde la interfaz");
      const l = await jget(`/buckets/${EJ_BUCKET}/objects?limit=1000`);
      x.comprueba(l.objects.some(o => o.key === "saludo.txt"), `LIST incluye saludo.txt (${l.count} objeto(s) en el bucket)`);
      x.paso("Borrar");
      const d = await api(objPath(EJ_BUCKET, "saludo.txt"), {method: "DELETE"});
      x.comprueba(d.ok, `DELETE → ${d.status}`);
      const g = await x.get("saludo.txt");
      x.comprueba(g.status === 404, "GET → 404: el objeto ya no existe", `GET → ${g.status}, se esperaba 404`);
    },
  },
  {
    id: "cualquiera", icono: "🔀", titulo: "Cualquier nodo atiende",
    demuestra: "No hay gateway ni líder: todos los nodos pueden coordinar cualquier petición.",
    pasos: ["Escribe un objeto a través de cada nodo", "Lee cada objeto a través de un nodo distinto"],
    esperado: "Todas las escrituras y lecturas funcionan, sea cual sea el nodo elegido.",
    consola: "./boveda --via node1 put --text hola a.txt\n./boveda --via node2 get a.txt",
    requisito: st => ejFaltan(st, Math.max(2, st.settings.write_quorum)),
    async run(x) {
      const ns = await x.nodos();
      x.paso("Escribir a través de cada nodo");
      for (const n of ns) await x.sube(`via-${n.node_id}.txt`, `escrito por ${n.node_id}`, ejUrl(n));
      x.paso("Leer a través de otro nodo");
      for (let i = 0; i < ns.length; i++) await x.lee(`via-${ns[i].node_id}.txt`, `escrito por ${ns[i].node_id}`, ejUrl(ns[(i + 1) % ns.length]));
    },
  },
  {
    id: "grande", icono: "🧱", titulo: "Objeto grande",
    demuestra: "Los objetos grandes se trocean en bloques, cada uno con su SHA-256.",
    pasos: ["Genera 10 MB de datos aleatorios y los sube", "Los descarga y los compara byte a byte", "Borra el objeto"],
    esperado: "Se guarda en varios bloques y vuelve idéntico.",
    consola: "./boveda put mi-fichero.bin\n./boveda verify mi-fichero.bin",
    requisito: st => ejFaltan(st, st.settings.write_quorum),
    async run(x) {
      const datos = new Uint8Array(10 * 1024 * 1024);
      for (let i = 0; i < datos.length; i += 65536) crypto.getRandomValues(datos.subarray(i, i + 65536));
      x.alFinal("Objeto de 10 MB borrado", () => api(objPath(EJ_BUCKET, "grande.bin"), {method: "DELETE"}));
      x.paso("Subir 10 MB");
      const p = await x.sube("grande.bin", datos);
      const bloques = Math.ceil(datos.length / x.s.chunk_size);
      x.comprueba(p.d.chunks === bloques, `${p.d.chunks} bloque(s) de hasta ${fmtBytes(x.s.chunk_size)} · ${p.ms} ms`, `Se esperaban ${bloques} bloques y hay ${p.d.chunks}`);
      x.paso("Descargar y comparar");
      const g = await x.get("grande.bin");
      x.comprueba(g.ok && ejIguales(g.bytes, datos), `Los ${fmtBytes(g.bytes.length)} descargados son idénticos · ${g.ms} ms`, "Lo descargado NO coincide con lo subido");
    },
  },
  {
    id: "caida", icono: "☠", titulo: "Se cae un nodo",
    demuestra: "Con un nodo muerto se sigue leyendo y escribiendo, y sus copias se rehacen en otro.",
    pasos: ["Sube un objeto y mata un nodo que lo guarda", "Lee y escribe con el nodo caído", "Espera a que el clúster rehaga las copias", "Arranca el nodo y espera a que se ponga al día"],
    esperado: "Ninguna lectura falla. Pasado el tiempo de reparación vuelve a haber todas las copias, aun sin ese nodo.",
    consola: "./boveda kill node2\n./boveda get doc.txt\n./boveda wait converged\n./boveda start node2",
    requisito: st => ejAdmin() || ejFaltan(st, st.settings.replication_factor + 1),
    async run(x) {
      x.paso("Preparar");
      const p = await x.sube("caida.txt", "sobrevive a una caída");
      const v = p.d.replicas.find(i => i !== p.d.coordinator) || p.d.replicas[0];
      x.paso(`Cae ${v}, que guarda una copia`);
      await x.mata([v]);
      await x.lee("caida.txt", "sobrevive a una caída");
      await x.subeInsistiendo("caida-durante.txt", "escrito con un nodo caído");
      x.paso(`Reparación automática (empieza tras ${x.s.repair_delay_s} s caído)`);
      await x.caidos([v]);
      await x.converge(x.s.repair_delay_s + 120);
      x.info(`Hay ${x.s.replication_factor} copias de cada objeto sin contar con ${v}`);
      x.paso(`Vuelve ${v}`);
      await x.arranca([v]); await x.sanos([v]); await x.converge();
      await x.lee("caida.txt", "sobrevive a una caída"); await x.lee("caida-durante.txt", "escrito con un nodo caído");
    },
  },
  {
    id: "dos", icono: "💥", titulo: "Dos caídas a la vez",
    demuestra: "El servicio aguanta el fallo simultáneo de dos nodos, que es lo que se exige en la defensa.",
    pasos: ["Sube 20 objetos", "Mata dos nodos en el mismo instante", "Lee los 20, escribe y borra con los dos caídos", "Los arranca y comprueba que todo converge"],
    esperado: "Los 20 objetos se leen bien durante el fallo. Al volver los nodos, todas las copias están en su sitio.",
    aviso: st => st.settings.write_quorum >= 3 ? "" : `Con W=${st.settings.write_quorum}, una escritura confirmada puede estar sólo en ${st.settings.write_quorum} nodo(s): no se garantiza para cualquier par. Para garantizarlo, arranca con REPLICATION_FACTOR=5 WRITE_QUORUM=3 READ_QUORUM=3.`,
    consola: "./boveda fill 20\n./boveda kill node2\n./boveda kill node3\n./boveda ls\n./boveda start node2\n./boveda start node3\n./boveda wait converged",
    requisito: st => ejAdmin() || ejFaltan(st, Math.max(st.settings.write_quorum, st.settings.read_quorum) + 2),
    async run(x) {
      const claves = Array.from({length: 20}, (_, i) => `dos/${String(i).padStart(2, "0")}.txt`);
      const leeTodo = async cuando => {
        const malos = [];
        for (const c of claves) { const g = await x.get(c); if (!g.ok || g.texto !== `contenido de ${c}`) malos.push(`${c} (HTTP ${g.status})`); }
        x.comprueba(!malos.length, `Los 20 objetos se leen bien ${cuando}`, `Fallaron ${malos.length} lecturas ${cuando}: ${malos.slice(0, 3).join(", ")}`);
      };
      x.paso("Preparar");
      let p;
      for (const c of claves) { p = await x.put(c, `contenido de ${c}`); if (!p.ok) throw new Error(`PUT ${c} → HTTP ${p.status}: ${p.d.error || ""}`); }
      x.linea("ok", "20 objetos subidos");
      await x.sube("dos/borrar.txt", "se borrará durante el fallo");
      const v = p.d.replicas.filter(i => i !== p.d.coordinator).slice(0, 2);
      x.paso(`Caen ${v.join(" y ")} en el mismo instante`);
      await x.mata(v);
      x.paso("Servicio durante el fallo");
      await leeTodo("con dos nodos caídos");
      await x.subeInsistiendo("dos/durante.txt", "escrito con dos nodos caídos");
      let d; await x.hasta("DELETE con dos nodos caídos", async () => (d = await api(objPath(EJ_BUCKET, "dos/borrar.txt"), {method: "DELETE"})).ok, 60);
      x.paso("Recuperación");
      await x.arranca(v); await x.sanos(v); await x.converge();
      await leeTodo("tras la recuperación");
      await x.lee("dos/durante.txt", "escrito con dos nodos caídos");
      const g = await x.get("dos/borrar.txt");
      x.comprueba(g.status === 404, "El objeto borrado no reaparece", `El objeto borrado respondió ${g.status}`);
    },
  },
  {
    id: "particion", icono: "✂", titulo: "Partición de red",
    demuestra: "Con la red partida en dos, cada lado con quórum sigue trabajando; al curarla se ponen de acuerdo.",
    pasos: ["Parte la red en dos grupos", "Escribe una versión distinta del mismo objeto en cada lado", "Cura la red y lee desde los dos"],
    esperado: "Durante la partición cada lado ve su versión. Después todos ven la misma: gana la de sello mayor y la otra se pierde.",
    consola: "./boveda run escenarios/particion.txt",
    requisito: st => ejFaltan(st, 2 * Math.max(st.settings.write_quorum, st.settings.read_quorum)),
    async run(x) {
      const ns = await x.nodos(), k = Math.max(x.s.write_quorum, x.s.read_quorum), a = ns.slice(0, k), b = ns.slice(k);
      x.paso("Preparar"); await x.sube("particion.txt", "versión inicial");
      x.paso(`Partir la red: ${ejIds(a)} | ${ejIds(b)}`);
      x.curaAlFinal();
      await jpost("/cluster/partition", {groups: [a.map(n => n.node_id), b.map(n => n.node_id)]});
      await x.separados(a, b);
      x.paso("Escribir en los dos lados");
      await x.sube("particion.txt", "versión del lado A", ejUrl(a[0]));
      await x.sube("particion.txt", "versión del lado B", ejUrl(b[0]));
      await x.lee("particion.txt", "versión del lado A", ejUrl(a[a.length - 1]));
      await x.lee("particion.txt", "versión del lado B", ejUrl(b[b.length - 1]));
      x.paso("Curar la red");
      await jpost("/cluster/heal"); await x.sanos(ns.map(n => n.node_id)); await x.converge();
      const ga = await x.get("particion.txt", ejUrl(a[0])), gb = await x.get("particion.txt", ejUrl(b[0]));
      x.comprueba(ga.ok && gb.ok && ga.texto === gb.texto && ga.texto.startsWith("versión del lado"), `Los dos lados leen lo mismo: “${ga.texto}”`, `Siguen distintos: “${ga.texto}” y “${gb.texto}”`);
    },
  },
  {
    id: "minoria", icono: "🏝", titulo: "Nodo aislado",
    demuestra: "Un nodo solo no llega al quórum: prefiere rechazar la escritura a confirmar algo que podría perderse.",
    pasos: ["Aísla un nodo del resto", "Intenta escribir a través de él y a través de la mayoría", "Cura la red"],
    esperado: "El aislado responde 503 y no publica nada. La mayoría sigue escribiendo.",
    consola: "./boveda isolate node5\n./boveda --via node5 put --text x a.txt   # 503\n./boveda heal",
    requisito: st => st.settings.write_quorum < 2 ? "Necesita W ≥ 2." : ejFaltan(st, st.settings.write_quorum + 1),
    async run(x) {
      const ns = await x.nodos(), solo = ns[ns.length - 1], resto = ns.slice(0, -1);
      x.paso(`Aislar ${solo.node_id}`);
      x.curaAlFinal();
      await jpost("/cluster/partition", {groups: [[solo.node_id]]});
      await x.separados([solo], resto);
      x.paso("Escribir en cada lado");
      const r = await x.put("aislado.txt", "no debería confirmarse", ejUrl(solo));
      x.comprueba(r.status === 503, `PUT vía ${solo.node_id} → 503: ${r.d.error}`, `El nodo aislado respondió ${r.status}, se esperaba 503`);
      await x.sube("mayoria.txt", "escrito por la mayoría", ejUrl(resto[0]));
      x.paso("Curar la red");
      await jpost("/cluster/heal"); await x.sanos(ns.map(n => n.node_id)); await x.converge();
      await x.lee("mayoria.txt", "escrito por la mayoría", ejUrl(solo));
      const g = await x.get("aislado.txt", ejUrl(solo));
      x.comprueba(g.status === 404, "La escritura rechazada no dejó rastro (404)", `aislado.txt respondió ${g.status}`);
    },
  },
  {
    id: "corrupcion", icono: "🧬", titulo: "Copia corrupta",
    demuestra: "Una copia dañada en disco nunca llega al cliente: se detecta por su SHA-256 y se repone sola.",
    pasos: ["Estropea a propósito el bloque de una copia", "Lee el objeto: el sistema se topa con la copia dañada", "Revisa el disco (scrub) y espera a la reparación"],
    esperado: "El GET devuelve los datos correctos y la copia mala se sustituye por una buena.",
    consola: "./boveda run escenarios/corrupcion.txt",
    requisito: st => ejFaltan(st, Math.max(2, st.settings.write_quorum)),
    async run(x) {
      const texto = "contenido que no se puede estropear";
      x.paso("Preparar"); await x.sube("integridad.txt", texto);
      x.paso("Estropear una copia");
      const antes = await x.lee("integridad.txt", texto);  // se daña justo la copia que sirve las lecturas
      const c = await jpost("/cluster/chaos/corrupt", {bucket: EJ_BUCKET, key: "integridad.txt", node: antes.sirve});
      x.comprueba(c.corrupted, `Bloque dañado en el disco de ${c.node}`);
      x.paso("Leer con la copia dañada");
      const g = await x.lee("integridad.txt", texto);
      x.info(`Copias probadas: ${g.intentos}`);
      x.comprueba(g.intentos.includes(`${c.node}=corrupto`), `La copia de ${c.node} se detectó y se descartó`, `La lectura no pasó por la copia dañada de ${c.node}`);
      x.paso("Revisar y reparar");
      const s = (await jpost(`/cluster/scrub?node=${encodeURIComponent(c.node)}`)).reports[c.node];
      x.info(`Scrub de ${c.node}: ${s.checked} bloques, ${s.corrupt.length} corrupto(s)${s.corrupt.length ? "" : " (el GET ya había avisado y se retiró)"}`);
      await x.hasta(`${c.node} vuelve a tener una copia sana`, async () => {
        const d = await jget(`/cluster/locate?${new URLSearchParams({bucket: EJ_BUCKET, key: "integridad.txt"})}`);
        return d.replicas.filter(r => r.complete).length >= Math.min(x.s.replication_factor, x.st.nodes.filter(n => n.membership === "ACTIVE").length);
      }, 60);
      const f = await x.lee("integridad.txt", texto);
      x.comprueba(!/corrupto/.test(f.intentos), `Ya no aparece ninguna copia corrupta (${f.intentos})`);
    },
  },
  {
    id: "lento", icono: "🐢", titulo: "Nodo lento",
    demuestra: "Un nodo que tarda en contestar retrasa algunas operaciones, pero no las hace fallar ni estropea los datos.",
    pasos: ["Mide un PUT y un GET normales", "Añade 3 s de retraso a un nodo y repite", "Quita el retraso"],
    esperado: "Todo sigue respondiendo bien, aunque las peticiones que necesitan al nodo lento tardan varios segundos.",
    consola: "./boveda slow node2 3000\n./boveda put --text hola a.txt\n./boveda heal",
    requisito: st => ejFaltan(st, st.settings.write_quorum + 1),
    async run(x) {
      x.paso("Sin fallos");
      const p0 = await x.sube("lento.txt", "antes"), g0 = await x.lee("lento.txt", "antes");
      x.info(`PUT ${p0.ms} ms · GET ${g0.ms} ms`);
      const v = p0.d.replicas.find(i => i !== p0.d.coordinator);
      x.paso(`${v} responde con 3 s de retraso`);
      x.curaAlFinal();
      await jpost("/cluster/faults", {node: v, delay_ms: 3000});
      const p1 = await x.sube("lento.txt", "con un nodo lento"), g1 = await x.lee("lento.txt", "con un nodo lento");
      x.info(`PUT ${p1.ms} ms · GET ${g1.ms} ms`);
      x.paso("Quitar el retraso");
      await jpost("/cluster/heal"); await x.sanos([v]); await x.converge();
    },
  },
  {
    id: "perdida", icono: "⚡", titulo: "Mensajes perdidos",
    demuestra: "Aunque un nodo pierda mensajes, todo lo que el sistema confirmó se conserva.",
    pasos: ["Hace que el nodo que coordina pierda el 30 % de sus mensajes", "Sube 15 objetos a través de él y anota cuáles confirma", "Cura la red y lee todos los confirmados"],
    esperado: "Alguna escritura puede responder 503, pero ninguna confirmada se pierde.",
    consola: "./boveda run escenarios/red-lenta.txt",
    requisito: st => ejFaltan(st, st.settings.write_quorum + 1),
    async run(x) {
      const ns = await x.nodos(), n = ns[ns.length - 1], ok = [];
      x.paso(`${n.node_id} pierde el 30 % de los mensajes que envía`);
      x.curaAlFinal();
      await jpost("/cluster/faults", {node: n.node_id, loss: 0.3});
      for (let i = 0; i < 15; i++) { const c = `perdida/${i}.txt`, t = `mensaje ${i} · ${Date.now()}`; if ((await x.put(c, t, ejUrl(n))).ok) ok.push([c, t]); }
      x.comprueba(ok.length > 0, `${ok.length} de 15 escrituras confirmadas · ${15 - ok.length} rechazadas con error`, "Ninguna escritura se confirmó");
      x.paso("Curar la red y comprobar");
      await jpost("/cluster/heal"); await x.sanos(ns.map(m => m.node_id)); await x.converge();
      let bien = 0; for (const [c, t] of ok) if ((await x.get(c)).texto === t) bien++;
      x.comprueba(bien === ok.length, `Las ${ok.length} confirmadas se leen bien`, `Sólo ${bien} de ${ok.length} confirmadas se leen bien`);
    },
  },
  {
    id: "escalar", icono: "📈", titulo: "Crecer y decrecer",
    demuestra: "Se añaden y se retiran nodos en caliente: los datos se reparten solos y no se pierde nada.",
    pasos: ["Sube 30 objetos y crea 2 nodos", "Espera a que reciban su parte", "Vacía los 2 nodos, los retira y los elimina"],
    esperado: "Los nodos nuevos reciben copias. Al retirarlos, los 30 objetos siguen completos.",
    consola: "./boveda run escenarios/escalar.txt",
    requisito: st => ejAdmin() || ejFaltan(st, st.settings.replication_factor),
    async run(x) {
      const claves = Array.from({length: 30}, (_, i) => `escalar/${i}.txt`);
      const leeTodo = async cuando => {
        let bien = 0; for (const c of claves) if ((await x.get(c)).texto === `dato ${c}`) bien++;
        x.comprueba(bien === claves.length, `Los 30 objetos se leen bien ${cuando}`, `Sólo ${bien} de 30 se leen bien ${cuando}`);
      };
      x.paso("Preparar");
      for (const c of claves) { const p = await x.put(c, `dato ${c}`); if (!p.ok) throw new Error(`PUT ${c} → HTTP ${p.status}: ${p.d.error || ""}`); }
      x.linea("ok", "30 objetos subidos");
      x.paso("Crear 2 nodos");
      const nuevos = (await jpost("/cluster/nodes", {count: 2, weight: 1})).created.map(c => c.node_id);
      x.linea("ok", `Creados ${nuevos.join(" y ")}`);
      try {
        await x.sanos(nuevos, 90);
        await x.hasta("Los nodos nuevos reciben copias", async () => (await x.nodos()).filter(n => nuevos.includes(n.node_id) && n.counts.records > 0).length === 2, 90);
        await x.converge(180);
        for (const n of (await x.nodos()).filter(m => nuevos.includes(m.node_id))) x.info(`${n.node_id} guarda ${n.counts.records} objeto(s)`);
        await leeTodo("con los nodos nuevos");
        x.paso(`Retirar ${nuevos.join(" y ")}`);
        for (const i of nuevos) await jpost(`/cluster/nodes/${i}/drain`);
        await x.hasta("Entregan todas sus copias y quedan retirados", async () => {
          const st = await jget("/cluster/status?limit=1", 15000);
          return nuevos.every(i => st.nodes.find(n => n.node_id === i).membership === "DECOMMISSIONED");
        }, 180);
        for (const i of nuevos) await jpost(`/cluster/nodes/${i}?wipe=true&forget=true`, null, "DELETE", otherUrl(nuevos));
      } catch (e) { x.info(`${nuevos.join(" y ")} se quedan en el clúster; puedes drenarlos y eliminarlos desde “acciones”`); throw e; }
      x.linea("ok", "Procesos eliminados");
      await x.converge(); await leeTodo("tras retirarlos");
    },
  },
];

// ------------------------------------------------------------------ interfaz
let ejSel = EJEMPLOS[0], ejActivo = null;
const ejEstado = {};  // id -> "ok" | "bad" (última ejecución en esta página)

function ejLista() {
  $("#ej-lista").innerHTML = EJEMPLOS.map(e => `<button class="ej-item" data-ej="${e.id}" aria-pressed="${e === ejSel}">
    <span aria-hidden="true">${e.icono}</span><span>${esc(e.titulo)}</span>
    <span class="ej-${ejEstado[e.id] || ""}">${{ok: "✔ bien", bad: "✖ falló"}[ejEstado[e.id]] || ""}</span></button>`).join("");
}
function ejDetalle() {
  const e = ejSel;
  $("#ej-info").innerHTML = `<h3>${e.icono} ${esc(e.titulo)}</h3><p>${esc(e.demuestra)}</p>
    <h4>Qué hace</h4><ol>${e.pasos.map(p => `<li>${esc(p)}</li>`).join("")}</ol>
    <h4>Qué debería pasar</h4><p>${esc(e.esperado)}</p>
    <details><summary>Lo mismo desde la consola</summary><pre>${esc(e.consola)}</pre></details>`;
  ejBotones();
}
function ejBotones() {
  const falta = lastStatus ? ejSel.requisito(lastStatus) : "Conectando con el clúster…";
  const aviso = !falta && ejSel.aviso ? ejSel.aviso(lastStatus) : "";
  $("#ej-run").disabled = !!ejActivo || !!falta;
  $("#ej-run").textContent = ejActivo ? "Ejecutando…" : "▶ Ejecutar";
  $("#ej-stop").hidden = !ejActivo;
  $("#ej-falta").textContent = ejActivo ? "" : falta ? `⚠ ${falta}` : aviso ? `⚠ ${aviso}` : "";
}
async function ejEjecuta() {
  const e = ejSel, x = ejActivo = new EjContexto(lastStatus), t0 = Date.now();
  $("#ej-log").innerHTML = ""; $("#ej-log-title").textContent = `Resultado: ${e.titulo}`; $("#ej-salida").hidden = false;
  ejBotones();
  let error = null;
  try { await e.run(x); } catch (err) { error = err; x.linea("bad", err.message); }
  x.limpiando = true;
  for (const [texto, fn] of x.limpieza.reverse()) {
    try { await fn(); if (texto) x.linea("info", `Limpieza: ${texto}`); }
    catch (err) { x.linea("bad", `Limpieza: ${err.message}`); error = error || err; }
  }
  const seg = Math.round((Date.now() - t0) / 1000);
  if (error instanceof EjDetenido) { delete ejEstado[e.id]; x.linea("info", `Detenido a los ${seg} s`); }
  else { ejEstado[e.id] = error ? "bad" : "ok"; x.linea(error ? "bad" : "ok", error ? `No salió como se esperaba (${seg} s)` : `Todo salió como se esperaba (${seg} s)`); }
  ejActivo = null; ejLista(); ejBotones(); refresh();
}
$("#ej-lista").addEventListener("click", ev => {
  const b = ev.target.closest("[data-ej]"); if (!b) return;
  ejSel = EJEMPLOS.find(e => e.id === b.dataset.ej); ejLista(); ejDetalle();
  $(`[data-ej="${ejSel.id}"]`).focus();
});
$("#ej-run").addEventListener("click", ejEjecuta);
$("#ej-stop").addEventListener("click", () => { if (ejActivo) { ejActivo.parar = true; $("#ej-stop").hidden = true; } });
document.addEventListener("boveda:estado", ejBotones);
window.addEventListener("beforeunload", ev => { if (ejActivo) ev.preventDefault(); });  // dejaría nodos caídos o la red partida
ejLista(); ejDetalle();
