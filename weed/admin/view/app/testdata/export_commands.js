// Shows each secret in the dialogs for access keys and in the one of a new service account.
// stdin: {script, page, secrets}, stdout: for each secret the commands of the three dialogs.
const vm = require('node:vm');
const { script, page, secrets } = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));

const byId = {};
Object.assign(globalThis, {
    window: globalThis,
    addEventListener() {},
    document: { addEventListener() {}, getElementById: id => byId[id] ??= {} },
    bootstrap: { Modal: class { show() {} } },
});
for (const [, body] of page.matchAll(/<script>(.*?)<\/script>/gs)) vm.runInThisContext(body);
vm.runInThisContext(script);
escapeHtmlForAttribute = escapeHtml;
let content;
showModal = (title, html) => { content = html; };
const textarea = () => content.match(/<textarea[^>]*>(.*?)<\/textarea>/s)[1]
    .replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&#039;/g, "'").replace(/&amp;/g, '&');

process.stdout.write(JSON.stringify(secrets.map(secret => {
    showSecretKey('KEY1', secret);
    const shown = textarea();
    showNewAccessKeyModal({ access_key: 'KEY1', secret_key: secret });
    const created = textarea();
    showCredentials({ access_key_id: 'KEY1', secret_access_key: secret });
    const example = `export AWS_ACCESS_KEY_ID=${byId.exampleAccessKey.textContent}\nexport AWS_SECRET_ACCESS_KEY=${byId.exampleSecretKey.textContent}`;
    return [shown, created, example];
})));
