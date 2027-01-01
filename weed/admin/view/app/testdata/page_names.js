// Runs the script of a rendered page on a small stand-in for the DOM.
// stdin: {page, escapeHtml, answers, call}, stdout: the HTML put into the page.
const vm = require('node:vm');
const { page, escapeHtml, answers, call } = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));

const inserted = {};
const element = id => ({
    id, style: {}, dataset: { pluginLane: 'default' },
    set innerHTML(html) { inserted[id] = html; },
    querySelector: () => element(id),
    addEventListener() {},
    replaceChildren() {},
});
const ready = [];
Object.assign(globalThis, {
    window: globalThis,
    addEventListener() {},
    setInterval() {},
    document: {
        getElementById: element,
        querySelectorAll: () => [],
        addEventListener: (event, run) => { if (event === 'DOMContentLoaded') ready.push(run); },
    },
    renderPluginSchedulerStatus() {},
    registerPolicyEditor() {},
    setupPolicyEditor() {},
    bootstrap: { Modal: class { show() {} } },
    basePath: path => path,
    fetch: async path => {
        const answer = Object.entries(answers).find(([prefix]) => path.startsWith(prefix));
        if (!answer) throw new Error('<u>no answer</u>');
        return { ok: true, json: async () => answer[1] };
    },
});

for (const [, body] of page.matchAll(/<script(?: type="text\/javascript")?>(.*?)<\/script>/gs)) {
    if (body.includes(call.defined_in)) vm.runInThisContext(body);
}
vm.runInThisContext(escapeHtml);
ready.forEach(run => run());
if (call.run) vm.runInThisContext(call.run);
process.on('exit', () => process.stdout.write(JSON.stringify(inserted)));
