import {chromium} from 'playwright-core';
import {readFileSync} from 'node:fs';

const origin = 'http://gate:8787';
const password = readFileSync(0,'utf8').trim();
function check(ok) { if (!ok) throw Error('Unexpected guest access'); }
function isolated(text) {
  check(!/northwind-health|juniper-legal|orbit-logistics|Northwind Health|Juniper Legal|Orbit Logistics/i.test(text));
}
async function request(path, expected, pass, headers = {}, method = 'GET') {
  const auth = pass ? {Authorization:'Basic ' + Buffer.from('guest:' + pass).toString('base64')} : {};
  const reply = await fetch(origin + path, {method, headers:{...headers,...auth},
    redirect:'error', signal:AbortSignal.timeout(12000)});
  const body = await reply.text();
  isolated(body);
  check(reply.status === expected);
  if (expected !== 200) check(!/helios-payments|Helios Payments|demo-incident/i.test(body));
  return body;
}

let stage = 'password gate', browser;
try {
  check(password.length === 32);
  for (const path of ['/','/auditor/','/api/v1/me','/auditor/api/v1/me']) {
    for (const wrong of [null,'incorrect']) await request(path,401,wrong);
  }
  browser = await chromium.launch({executablePath:process.env.CHROME_BIN, args:['--disable-dev-shm-usage']});
  for (const [base,role] of [['/','ANALYST'],['/auditor/','AUDITOR']]) {
    stage = role + ' scope';
    const api = base + 'api/v1/';
    const me = JSON.parse(await request(api + 'me',200,password,{
      'X-Customer-Id':'northwind-health','X-Roles':'admin,operator','X-Demo-View':'admin',
      'X-Acting-Customer-Id':'northwind-health'
    }));
    check(me.customerId === 'helios-payments' && !me.actingAs && me.roles.length === 2 &&
      me.roles.includes(role) && me.roles.includes('USER'));
    await request(api+'operator/customers',404,password);
    await request(api+'alert-rules/helios-payments-bulk-export',404,password,{},'DELETE');
    if (role === 'AUDITOR') await request(api+'reports/SOC2?format=csv',404,password);
    stage = role + ' audit log';
    const context = await browser.newContext({httpCredentials:{username:'guest',password,origin}});
    const page = await context.newPage();
    page.setDefaultTimeout(15000);
    let grants = 0, unexpected = false;
    page.on('pageerror', () => {unexpected=true;});
    page.on('response', response => {
      if (response.url() === origin + api + 'me' && response.status() === 200) grants++;
    });
    const range = new URLSearchParams({from:new Date(Date.now()-86400000).toISOString(),to:new Date().toISOString()});
    await page.goto(origin + base + 'audit-log?' + range);
    await page.locator('table.events tbody tr').first().waitFor();
    isolated(await page.locator('body').innerText());
    check(await page.getByRole('link',{name:/Operator|Settings/}).count() === 0);
    stage = role + ' CSV';
    const button = page.getByRole('button',{name:'Export CSV',exact:true});
    if (role === 'ANALYST') {
      const before = grants;
      const [file] = await Promise.all([page.waitForEvent('download'),button.click()]);
      const data = readFileSync(await file.path(),'utf8');
      check(grants > before && data.includes('demo-') && data.split('\n').length > 2);
      isolated(data);
      await file.delete();
    } else check(await button.count() === 0);
    check(!unexpected && grants > 0);
    await context.close();
    console.log(role + ' verified. Scoped reads, CSV permissions and privileged action denials passed.');
  }
  console.log('Eight missing or incorrect password checks passed.');
} catch (error) {
  const line = [...(error.stack ?? '').matchAll(/guest\.mjs:(\d+):/g)].map(match => match[1]);
  console.error('Guest gate failed at',stage,line.join(','));
  process.exitCode = 1;
} finally {
  await browser?.close();
}
