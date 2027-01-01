// Opens the policy dialog of a rendered S3 Tables page on a small stand-in for the DOM,
// and adds a statement. stdin: {page, scripts, init, editor, button}, stdout: the policy.
const vm = require('node:vm');
const { page, scripts, init, editor, button } = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));

const nothing = () => {};
function element(attributes) {
    const dataset = {};
    for (const [, name, value] of attributes.matchAll(/data-([\w-]+)="([^"]*)"/g)) {
        dataset[name.replace(/-./g, c => c[1].toUpperCase())] = value;
    }
    const clicks = [];
    return {
        dataset, value: '', style: {}, options: [],
        classList: { add: nothing, remove: nothing, contains: () => false },
        addEventListener: (event, run) => { if (event === 'click') clicks.push(run); },
        appendChild: nothing,
        querySelector: () => null,
        querySelectorAll: () => [],
        click() { clicks.forEach(run => run.call(this)); },
    };
}
const byId = {};
const buttons = [...page.matchAll(new RegExp(`<button[^>]* ${button}"[^>]*>`, 'g'))].map(([tag]) => element(tag));
Object.assign(globalThis, {
    window: globalThis,
    location: {},
    escapeHtml: text => text,
    alert: message => { throw new Error(message); },
    bootstrap: { Modal: class { show() {} hide() {} }, Tab: { getOrCreateInstance: () => ({ show: nothing }) } },
    document: {
        getElementById: id => byId[id] ??= element(page.match(new RegExp(`<[^>]* id="${id}"[^>]*>`))?.[0] ?? ''),
        querySelector: () => null,
        querySelectorAll: selector => selector === '.' + button ? buttons : [],
        createTextNode: nothing,
        createElement: () => element(''),
        addEventListener: nothing,
    },
    fetch: async () => ({ ok: true, json: async () => ({}) }),
});

(async () => {
    for (const script of scripts) vm.runInThisContext(script);
    vm.runInThisContext(init)();
    buttons[0].click();
    await new Promise(resolve => setImmediate(resolve));
    addPolicyStatement(editor);
    process.stdout.write(JSON.stringify(vm.runInThisContext('policyEditorStateToDoc')(policyEditorState(editor))));
})();
