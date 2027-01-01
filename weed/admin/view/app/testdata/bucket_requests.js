// Presses the buttons of a rendered Buckets page on a small stand-in for the DOM.
// stdin: {page, script, name}, stdout: {requests, lifecycle}.
const vm = require('node:vm');
const { page, script, name } = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));

const nothing = () => {};
function element(dataset) {
    const listeners = {};
    return new Proxy({
        dataset, style: {}, options: [], value: '', checked: false,
        classList: { add: nothing, remove: nothing },
        addEventListener: (event, run) => (listeners[event] ??= []).push(run),
        querySelectorAll: () => [],
        getAttribute: attribute => dataset[attribute.replace(/^data-/, '').replace(/-./g, c => c[1].toUpperCase())],
        fire(event) {
            for (const run of listeners[event] ?? []) run.call(this, { preventDefault: nothing, target: this });
        },
    }, { get: (target, key) => key in target ? target[key] : nothing });
}
const byId = {};
const button = element({ bucketName: name, currentQuota: '1' });
const ready = [];
const requests = [];
Object.assign(globalThis, {
    window: globalThis,
    location: { pathname: '/', reload: nothing },
    addEventListener: nothing,
    setTimeout: nothing,
    setInterval: nothing,
    alert: nothing,
    showAlert: nothing,
    confirm: () => true,
    registerPolicyEditor: nothing,
    setupPolicyEditor: nothing,
    loadPolicyTextareaIntoEditor: nothing,
    FormData: class { get() { return ''; } },
    bootstrap: { Modal: class { static getInstance() { return new this(); } show() {} hide() {} dispose() {} } },
    document: {
        body: element({}),
        getElementById: id => byId[id] ??= element({}),
        querySelector: () => null,
        querySelectorAll: selector => selector.endsWith('-btn') ? [button] : [],
        createElement: () => element({}),
        addEventListener: (event, run) => { if (event === 'DOMContentLoaded') ready.push(run); },
    },
    fetch: async (path, options) => {
        requests.push((options?.method ?? 'GET') + ' ' + path);
        const answer = { bucket: name, rules: [{ expiration_days: '<u>1</u>' }], users: [] };
        return { ok: true, json: async () => answer, text: async () => JSON.stringify(answer) };
    },
});
Object.defineProperty(globalThis, 'navigator', { value: {} });
const settled = () => new Promise(resolve => setImmediate(resolve));

(async () => {
    for (const [, body] of page.matchAll(/<script>(.*?)<\/script>/gs)) vm.runInThisContext(body);
    // admin.js is loaded after the page and has a deleteBucket of its own.
    const deleteOfPage = deleteBucket;
    vm.runInThisContext(script);
    ready.forEach(run => run());

    button.fire('click');
    await settled();
    const lifecycle = byId.bucketLifecycleContent.innerHTML;
    byId.lifecycleSaveAllBtn.fire('click');
    byId.lifecycleDeleteAllBtn.fire('click');
    byId.quotaForm.fire('submit');
    byId.ownerForm.fire('submit');
    deleteOfPage();
    confirmDeleteBucket(name);
    deleteBucket();
    await settled();
    process.stdout.write(JSON.stringify({ requests, lifecycle }));
})();
