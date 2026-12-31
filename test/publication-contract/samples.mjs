// Small files uploaded to the locked IPAB Host (5143ac18). Use known CIDs
// without implementing UnixFS; unfamiliar memory-only bytes get opaque CIDs.
export const fileCids = new Map([
  [
    "contract-file",
    "bafybeih3dl4injzrqeoyduqqrkuwfeuqlvvqdmm4t4oy5j2rhm7kvve5pa",
  ],
  ["second", "bafybeihjx2fhmmp4fa4b76e5kvbfk3h6elqen7lxw7qp6uf5me73khvu6e"],
  ["other", "bafybeid62nipbusvta4iwal6pd33j5lmnnjkffb7vk7cea73a2ux26ffma"],
  [
    "publish-fence",
    "bafybeiaa7pcix52qq7yal6ziwkwmgh343q7qai2knfhwa7ct2etpgyrfdi",
  ],
  [
    "cancel-fence",
    "bafybeih4o4eraaijywtamblzqjiezmy3pp6q3p2cinowx2wuuk24o7qane",
  ],
  ["draft-only", "bafybeig3tprlvtz4ta6dzyxokhs5wiznmhwsuk3myczjenungi5duxbnby"],
  [
    "divergent fence",
    "bafybeieo7nnc4v3zir7ge3fneekirikntvu7qeqzty2rkxo6nel4kbfwtm",
  ],
]);

export const coreBundle = {
  root: "bafybeihcpbrxfe6wet4jcajdmg4ybuuuxcewfapegkby4sdcmcmkhyemdu",
  file: "bafybeie5rxzxbgithlzb34x5tcm3whceiie2qryvgbgr32lje66etgluym",
  text: '{"bulletins":[],"description":"","generation":"019cf522-b000-7000-8000-000000000001","name":"R3 contract","rev":1,"tasks":[]}',
  carHex:
    "3aa265726f6f747381d82a58250001701220e278637293d624f891012361b980d294b8896281e432838e48626098a3e08c1d6776657273696f6e015f01701220e278637293d624f891012361b980d294b8896281e432838e48626098a3e08c1d12350a24017012209d8df37099133af21df2fd9899bb1c444209a84715304d1de96927bc499974c3120a73717561642e6a736f6e18b1010a02080158017012209d8df37099133af21df2fd9899bb1c444209a84715304d1de96927bc499974c3122a0a2401551220c713cdcc4985c683913a455a73ae2a249e083f446cf98fe7889e467c299a97f01200187d0a060802187d207da10101551220c713cdcc4985c683913a455a73ae2a249e083f446cf98fe7889e467c299a97f07b2262756c6c6574696e73223a5b5d2c226465736372697074696f6e223a22222c2267656e65726174696f6e223a2230313963663532322d623030302d373030302d383030302d303030303030303030303031222c226e616d65223a22523320636f6e7472616374222c22726576223a312c227461736b73223a5b5d7d",
};

const a = fileCids.get("contract-file");
const b = fileCids.get("second");
const trees = [
  [
    ["a", a],
    ["b", b],
  ],
  [
    ["a", b],
    ["b", b],
    ["c", a],
  ],
  [["c", a]],
  [
    ["c", a],
    ["winner", b],
  ],
  [
    ["ack", a],
    ["c", a],
    ["winner", b],
  ],
];
export const editedHeads = [
  "bafybeifo6kkcf362v72tjjauqsgqzn6rr3azdxt2iyl77pxj4whc6ndgqu",
  "bafybeiak6alhgviln253p2suicm5272itmzouhzygibmzoqxvdj2x2fbjy",
  "bafybeicyuo5t2ivugomwzdcw4mm4w5td4o6pgrhx4twjw5kiytqqxnuoqa",
  "bafybeigzktu75ray27uef7maa36dogrmztc5rwc3gtawkrj4vqd4uzvdd4",
  "bafybeigyoyhg2watc4nrvac6kizcctb67pz3tqxqo7rr6om7czeqfhbnfq",
];
export const treeCids = new Map(
  trees.map((tree, i) => [JSON.stringify(tree), editedHeads[i]]),
);
// Exported by generate-sample.mjs from a null root on pinned IPAB a80ebf70.
export const emptyDirectory = {
  root: "bafybeiczsscdsbs7ffqz55asqdf3smv6klcw3gofszvwlyarci47bgf354",
  carHex:
    "3aa265726f6f747381d82a5825000170122059948439065f29619ef41280cbb932be52c56d99c5966b65e0111239f098bbef6776657273696f6e01280170122059948439065f29619ef41280cbb932be52c56d99c5966b65e0111239f098bbef0a020801",
};
