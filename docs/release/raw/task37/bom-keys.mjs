// D-80 evidence helper: reads kafka-console-consumer output (print.partition, print.offset,
// print.key, key.separator '#K#') from stdin as BYTES and lists every record whose key starts
// with the UTF-8 BOM EF BB BF.
//   ... | node bom-keys.mjs
const chunks = [];
process.stdin.on('data', (d) => chunks.push(d)).on('end', () => {
  const buf = Buffer.concat(chunks);
  const lines = [];
  let start = 0;
  for (let i = 0; i < buf.length; i++) if (buf[i] === 0x0a) { lines.push(buf.subarray(start, i)); start = i + 1; }
  if (start < buf.length) lines.push(buf.subarray(start));
  const sep = Buffer.from('#K#');
  const bom = Buffer.from([0xef, 0xbb, 0xbf]);
  let records = 0;
  const hits = [];
  for (const l of lines) {
    // the console consumer puts the separator between every printed field:
    // Partition:N #K# Offset:N #K# <key> #K# <value>
    const a = l.indexOf(sep);
    const b = a < 0 ? -1 : l.indexOf(sep, a + sep.length);
    const c = b < 0 ? -1 : l.indexOf(sep, b + sep.length);
    if (c < 0) continue;
    records++;
    const key = l.subarray(b + sep.length, c);
    const where = `${l.subarray(0, a).toString('latin1')} ${l.subarray(a + sep.length, b).toString('latin1')}`;
    if (key.subarray(0, 3).equals(bom)) hits.push(`${where} key=<BOM>${key.subarray(3).toString('latin1')}`);
  }
  console.log(`records read: ${records}; keys starting with a BOM: ${hits.length}`);
  for (const h of hits) console.log('  ' + h);
});
