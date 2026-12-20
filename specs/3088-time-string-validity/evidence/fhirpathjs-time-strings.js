// Evaluates toTime() and convertsToTime() on time strings with the fhirpath.js
// reference implementation, for research R1-R5 of spec 3088.
//
// Run from a directory where fhirpath@5.1.0 is installed:
//   npm install fhirpath@5.1.0
//   NODE_PATH=$PWD/node_modules node <path-to>/fhirpathjs-time-strings.js
const fhirpath = require("fhirpath");
const version = require("fhirpath/package.json").version;

const inputs = [
  "25:61:00",
  "99:99",
  "24:00",
  "24:00:00",
  "23:60",
  "12:30:61",
  "23:59:60",
  "00:00",
  "23:59:59.999",
  "14",
  "14:34:28.123456789",
  "T14:34:28",
];

const show = (v) =>
  JSON.stringify(
    v.map((x) => (x !== null && typeof x === "object" ? x.toString() : x)),
  );

console.log(`fhirpath.js ${version}`);
console.log("| input | convertsToTime() | toTime() | toTime().toString() |");
console.log("| --- | --- | --- | --- |");
for (const s of inputs) {
  const run = (expr) => {
    try {
      return show(fhirpath.evaluate({}, expr));
    } catch (e) {
      return `error: ${e.message}`;
    }
  };
  console.log(
    `| \`'${s}'\` | ${run(`'${s}'.convertsToTime()`)} | ${run(`'${s}'.toTime()`)} | ${run(`'${s}'.toTime().toString()`)} |`,
  );
}
