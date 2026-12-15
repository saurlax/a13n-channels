import {
  React, ApiError, Button, Empty, ErrorPage, Input, Link, Loading, Page, Textarea,
  useAccess, useApp, useQuery, useQueryClient, useParams, useSearchParams, useTranslation,
} from "@a13n/console";
import { ChannelIcon, builtInPlatforms, type Platform } from "./channel-icon";
import { ConversationPage, MessagesList, messageText } from "./messages";
import { RoutePage } from "./routes";
import { ChannelSelect } from "./select";
import "./app.css";

const english = {
  title: "Channels", add: "Add channel", name: "Name", secret: "AppSecret",
  rename: "Rename channel", nameRequired: "Enter a channel name.", renameError: "Could not save the channel name. Try again.",
  channelType: "Channel type", qq: "QQ Bot", weixin: "Weixin ClawBot", github: "GitHub", github_app: "GitHub App", status: "Status",
  githubToken: "Classic personal access token", privateKey: "Private key (PEM)",
  webhookSecret: "Webhook secret", webhookPath: "Webhook callback path",
  webhook: "Webhook configured", webhookRequired: "Webhook secret required",
  copyPath: "Copy path", copied: "Copied", copyManually: "Select and copy the path above.",
  keepCurrent: "Leave blank to keep the current value",
  secretPlaceholder: "Leave blank to keep the current AppSecret", remove: "Delete", cancel: "Cancel", save: "Save",
  empty: "No channels yet", unconfigured: "Channels storage is not configured.",
  deleteTitle: "Delete channel",
  deleteBody: "This disconnects the channel and permanently deletes the messages saved locally for it.",
  error: "The operation could not be completed. Refresh the list and check the bot before trying again.",
  scan: "Scan with Weixin and confirm on your phone.", scanned: "Scanned. Confirm on your phone.",
  getCode: "Get QR code", verify: "Verify", verifyCode: "Verification code", pairingExpired: "Pairing ended. Get a new QR code.",
  loginRequired: "Pairing required", qr: "Weixin pairing QR code",
  bindingMethod: "Binding method", scanQQ: "Scan QR code", manual: "Enter credentials",
  qqQR: "QQ pairing QR code", qqScanHelp: "Scan with the QQ mobile app and authorize the bot.",
  qqScanReady: "Authorized", test: "Test connection", testing: "Testing connection…",
  testOK: "Connection successful", testFailed: "Connection test failed. Try again.", qrLoading: "Getting QR code…",
  connected: "Connected", connecting: "Connecting", inactive: "Inactive",
  reconnecting: "Reconnecting", errorState: "Connection error", unknown: "Unknown",
};

const chinese: typeof english = {
  title: "渠道", add: "添加渠道", name: "名称", secret: "AppSecret",
  rename: "重命名渠道", nameRequired: "请输入渠道名称。", renameError: "无法保存渠道名称，请重试。",
  channelType: "渠道类型", qq: "QQ 机器人", weixin: "微信 ClawBot", github: "GitHub", github_app: "GitHub App", status: "状态",
  githubToken: "Classic PAT", privateKey: "密钥",
  webhookSecret: "Webhook 密钥", webhookPath: "Webhook 回调路径",
  webhook: "已配置 Webhook", webhookRequired: "待设置 Webhook 密钥",
  copyPath: "复制路径", copied: "已复制", copyManually: "请选中并复制上方路径。",
  keepCurrent: "留空则保留当前值",
  secretPlaceholder: "留空则保留现有 AppSecret", remove: "删除", cancel: "取消", save: "保存",
  empty: "暂无渠道", unconfigured: "尚未配置渠道存储。",
  deleteTitle: "删除渠道",
  deleteBody: "删除后将断开该渠道的连接，并永久删除该渠道在本地保存的消息。",
  error: "操作未完成。请刷新列表并检查机器人状态后再试。",
  scan: "请用微信扫码并在手机上确认。", scanned: "已扫码，请在手机上确认。",
  getCode: "获取二维码", verify: "验证", verifyCode: "验证码", pairingExpired: "配对已结束，请重新获取二维码。",
  loginRequired: "待配对", qr: "微信配对二维码",
  bindingMethod: "绑定方式", scanQQ: "扫码绑定", manual: "手动填写",
  qqQR: "QQ绑定二维码", qqScanHelp: "请用手机QQ扫码，并授权绑定机器人。",
  qqScanReady: "已授权", test: "测试连接", testing: "正在测试连接…",
  testOK: "连接成功", testFailed: "连接测试失败，可重试。", qrLoading: "正在获取二维码…",
  connected: "已连接", connecting: "连接中", inactive: "未运行",
  reconnecting: "重连中", errorState: "连接异常", unknown: "未知",
};

type Account = { id: string; name: string; platform: Platform; account_id: string | null; state: string };
type Pairing = { login_id: string; qr_image: string; status: string };
type QQScan = { login_id: string; qr_image: string | null; status: "wait" | "confirmed" | "expired" | "failed" };
type Connector = {
  key: string; label: string; label_zh: string;
  fields: { key: string; label: string; label_zh: string; secret: boolean; required: boolean }[];
};
type Accounts = { configured: boolean; accounts: Account[]; qq_scan_available: boolean; connectors?: Connector[] };
type Action = { kind: "add" } | { kind: "edit"; account: Account };

const endpoint = (platform: Platform) => builtInPlatforms.some(value => value === platform)
  ? `/${platform}/accounts` : `/connectors/${encodeURIComponent(platform)}/accounts`;
const accountPath = (account: Account) => `${endpoint(account.platform)}/${encodeURIComponent(account.id)}`;
const platformName = (platform: Platform, text: typeof english, connectors: Connector[]) => {
  const connector = connectors.find(item => item.key === platform);
  if (connector) return text === chinese ? connector.label_zh : connector.label;
  const known = builtInPlatforms.find(value => value === platform);
  return known ? text[known] : platform;
};

function ChannelStatus({ state, text }: { state: string; text: typeof english }) {
  const statuses = {
    webhook: { label: text.webhook, tone: "info" },
    webhook_required: { label: text.webhookRequired, tone: "warning" },
    connected: { label: text.connected, tone: "success" },
    connecting: { label: text.connecting, tone: "info" },
    reconnecting: { label: text.reconnecting, tone: "info" },
    login_required: { label: text.loginRequired, tone: "warning" },
    inactive: { label: text.inactive, tone: "neutral" },
    error: { label: text.errorState, tone: "danger" },
  };
  const { label, tone } = statuses[state as keyof typeof statuses] ?? { label: text.unknown, tone: "neutral" };
  return (
    <span className="a13n-channel-status" data-tone={tone}>
      <span className="a13n-channel-status-dot" aria-hidden="true" />
      {label}
    </span>
  );
}

async function requireSuccess(response: Response) {
  if (!response.ok) throw new Error(`Channel request failed (${response.status})`);
  return response;
}

function ChannelEditorHeader({ account, label, text, titleId }: {
  account: Account;
  label: string;
  text: typeof english;
  titleId: string;
}) {
  const app = useApp();
  const client = useQueryClient();
  const dialog = React.useRef<HTMLDialogElement>(null);
  const [draft, setDraft] = React.useState(account.name);
  const [pending, setPending] = React.useState(false);
  const [error, setError] = React.useState("");

  function openRename() {
    setDraft(account.name);
    setError("");
    dialog.current?.showModal();
  }

  async function saveName(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (pending) return;
    const name = draft.trim();
    if (name === account.name) {
      dialog.current?.close();
      return;
    }
    if (!name) {
      setError(text.nameRequired);
      return;
    }
    setPending(true);
    setError("");
    try {
      const response = await requireSuccess(await app.request(`/accounts/${encodeURIComponent(account.id)}`, {
        method: "PATCH",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ name }),
      }));
      const saved = await response.json() as { name: string };
      const queryKey = app.queryKey("channel-accounts");
      client.setQueryData<Accounts>(queryKey, current => current && ({
        ...current,
        accounts: current.accounts.map(item => item.id === account.id ? { ...item, name: saved.name } : item),
      }));
      dialog.current?.close();
      void client.invalidateQueries({ queryKey });
      void client.invalidateQueries({ queryKey: app.queryKey("channel-conversations") });
    } catch {
      setError(text.renameError);
    } finally {
      setPending(false);
    }
  }

  return (
    <header className="a13n-channel-edit-header">
      <div className="a13n-channel-edit-title">
        <h2 id={titleId}>{account.name}</h2>
        <Button type="button" variant="ghost" size="icon-xs" aria-label={text.rename} onClick={openRename}>
          <svg aria-hidden="true" width="14" height="14" viewBox="0 0 24 24" fill="none"
            stroke="currentColor" strokeWidth="1.75" strokeLinecap="round" strokeLinejoin="round">
            <path d="M15 5l4 4M4 20l4.5-1 11-11a1.4 1.4 0 0 0 0-2l-1.5-1.5a1.4 1.4 0 0 0-2 0l-11 11L4 20Z" />
          </svg>
        </Button>
      </div>
      <p id={`${titleId}-description`} className="a13n-channel-icon-label">
        <ChannelIcon platform={account.platform} />{label}
      </p>
      <dialog ref={dialog} className="a13n-qq-dialog a13n-channel-rename-dialog"
        aria-labelledby={`${titleId}-rename`} onCancel={(event) => {
          event.preventDefault();
          event.stopPropagation();
          if (!pending) dialog.current?.close();
        }}>
        <form aria-busy={pending} onSubmit={saveName}>
          <h2 id={`${titleId}-rename`}>{text.rename}</h2>
          <label>{text.name}
            <Input name="name" value={draft} required maxLength={80} readOnly={pending}
              aria-invalid={Boolean(error)} aria-describedby={error ? `${titleId}-name-error` : undefined}
              onChange={(event) => { setDraft(event.currentTarget.value); setError(""); }} />
          </label>
          {error && <p id={`${titleId}-name-error`} role="alert">{error}</p>}
          <div className="a13n-qq-actions">
            <Button type="button" variant="outline" disabled={pending} onClick={() => dialog.current?.close()}>
              {text.cancel}
            </Button>
            <Button type="submit" disabled={pending}>{text.save}</Button>
          </div>
        </form>
      </dialog>
    </header>
  );
}

function DeleteChannelDialog({ account, text, dismiss, onDeleted }: {
  account: Account;
  text: typeof english;
  dismiss: () => void;
  onDeleted: () => void;
}) {
  const app = useApp();
  const client = useQueryClient();
  const dialog = React.useRef<HTMLDialogElement>(null);
  const titleId = React.useId();
  const [pending, setPending] = React.useState(false);
  const [failed, setFailed] = React.useState(false);

  React.useEffect(() => {
    dialog.current?.showModal();
  }, []);

  function cancel() {
    dialog.current?.close();
    dismiss();
  }

  async function submit(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (pending) return;
    setPending(true);
    setFailed(false);
    try {
      await requireSuccess(await app.request(accountPath(account), { method: "DELETE" }));
    } catch {
      setFailed(true);
      setPending(false);
      return;
    }
    void client.invalidateQueries({ queryKey: app.queryKey("channel-accounts") });
    void client.invalidateQueries({ queryKey: app.queryKey("channel-conversations") });
    onDeleted();
  }

  return (
    <dialog ref={dialog} className="a13n-qq-dialog" aria-labelledby={titleId}
      aria-describedby={`${titleId}-description`}
      onCancel={(event) => { event.preventDefault(); if (!pending) cancel(); }}>
      <form onSubmit={submit}>
        <header className="a13n-channel-edit-header">
          <h2 id={titleId}>{text.deleteTitle}</h2>
          <p>{account.name}</p>
        </header>
        <p id={`${titleId}-description`}>{text.deleteBody}</p>
        {failed && <p role="alert">{text.error}</p>}
        <div className="a13n-qq-actions">
          <Button type="button" variant="outline" disabled={pending} onClick={cancel}>{text.cancel}</Button>
          <Button type="submit" variant="destructive" disabled={pending}>{text.deleteTitle}</Button>
        </div>
      </form>
    </dialog>
  );
}

function WebhookPath({ id, text }: { id: string; text: typeof english }) {
  const path = "/api/v1/app-webhooks/saurlax.channels/github-app/" + encodeURIComponent(id);
  const [feedback, setFeedback] = React.useState("");
  async function copy() {
    try {
      await navigator.clipboard.writeText(path);
      setFeedback(text.copied);
    } catch {
      setFeedback(text.copyManually);
    }
  }
  return <div>
    <label>{text.webhookPath}
      <Textarea readOnly rows={2} value={path} onFocus={event => event.currentTarget.select()} />
    </label>
    <div className="a13n-channel-webhook-actions">
      <Button type="button" variant="outline" onClick={copy}>{text.copyPath}</Button>
      <span role="status">{feedback}</span>
    </div>
  </div>;
}

function AccountDialog({ action, text, dismiss, editChannel, requestDelete, qqScanAvailable, connectors }: {
  action: Action;
  text: typeof english;
  dismiss: () => void;
  editChannel: (account: Account) => void;
  requestDelete: (account: Account) => void;
  qqScanAvailable: boolean;
  connectors: Connector[];
}) {
  const app = useApp();
  const client = useQueryClient();
  const dialog = React.useRef<HTMLDialogElement>(null);
  const form = React.useRef<HTMLFormElement>(null);
  const titleId = React.useId();
  const add = action.kind === "add";
  const account = action.kind === "add" ? null : action.account;
  const editing = action.kind === "edit";
  const [platform, setPlatform] = React.useState<Platform>(account?.platform ?? "qq");
  const [qqMethod, setQQMethod] = React.useState(add && qqScanAvailable ? "scan" : "manual");
  const [scan, setScan] = React.useState<QQScan | null>(null);
  const [scanFailed, setScanFailed] = React.useState(false);
  const [scanAttempt, setScanAttempt] = React.useState(0);
  const [draftAppId, setDraftAppId] = React.useState(account?.account_id ?? "");
  const [hasSecret, setHasSecret] = React.useState(false);
  const qqFields = platform === "qq";
  const weixinFields = platform === "weixin";
  const githubFields = platform === "github" || platform === "github_app";
  const connector = connectors.find(item => item.key === platform);
  const scanning = qqFields && qqMethod === "scan";
  const scanReady = scan?.status === "confirmed";
  const [pending, setPending] = React.useState(false);
  const [failed, setFailed] = React.useState<boolean | string>(false);

  const [connection, setConnection] = React.useState<"idle" | "testing" | "success" | "failed">("idle");
  const activeTest = React.useRef<AbortController | null>(null);
  const testing = connection === "testing";

  async function testConnection() {
    if (activeTest.current || pending) return;
    const scanPath = scanning && scanReady && scan ? `/qq/pair/${encodeURIComponent(scan.login_id)}/test` : null;
    let credentials: Record<string, string> | undefined;
    if (!scanPath) {
      if (scanning || !form.current) return;
      const appID = form.current.elements.namedItem("app_id") as HTMLInputElement;
      const appSecret = form.current.elements.namedItem("app_secret") as HTMLInputElement;
      if (!appID.reportValidity() || !appSecret.reportValidity()) return;
      credentials = { app_id: appID.value, app_secret: appSecret.value };
    }
    const controller = new AbortController();
    activeTest.current = controller;
    setConnection("testing");
    try {
      const path = scanPath ?? "/qq/test";
      const target = editing && account ? `${path}?channel_id=${encodeURIComponent(account.id)}` : path;
      await requireSuccess(await app.request(target, {
        method: "POST", signal: controller.signal,
        ...(credentials && { headers: { "Content-Type": "application/json" }, body: JSON.stringify(credentials) }),
      }));
      if (!controller.signal.aborted) setConnection("success");
    } catch {
      if (!controller.signal.aborted) setConnection("failed");
    } finally {
      if (activeTest.current === controller) activeTest.current = null;
    }
  }

  React.useEffect(() => {
    if (scanning && scanReady) void testConnection();
    return () => {
      activeTest.current?.abort();
      activeTest.current = null;
    };
  }, [scanning, scanReady, scan?.login_id, platform]);

  React.useEffect(() => {
    if (!scanning) {
      setScanAttempt(0);
      setScan(null);
      setScanFailed(false);
      return;
    }
    if (!scanAttempt) return;
    const controller = new AbortController();
    let path: string | undefined;
    function cancel() {
      if (path) void app.request(path, { method: "DELETE" }).catch(() => {});
    }
    async function watch() {
      setScan(null);
      setScanFailed(false);
      // Read the returned session ID even if the form closes before the SDK supplies its QR code.
      try {
        const start = await requireSuccess(await app.request("/qq/pair", { method: "POST" }));
        let result = await start.json() as QQScan;
        path = `/qq/pair/${encodeURIComponent(result.login_id)}`;
        if (controller.signal.aborted) {
          cancel();
          return;
        }
        setScan(result);
        while (result.status === "wait") {
          await new Promise((resolve) => setTimeout(resolve, 1000));
          if (controller.signal.aborted) return;
          result = await (await requireSuccess(await app.request(path, { signal: controller.signal }))).json();
          if (controller.signal.aborted) return;
          setScan(result);
        }
        if (result.status !== "confirmed") setScanFailed(true);
      } catch {
        if (!controller.signal.aborted) setScanFailed(true);
      }
    }
    void watch();
    return () => {
      controller.abort();
      cancel();
    };
  }, [scanning, scanAttempt]);

  function readChannelName() {
    if (!form.current?.reportValidity()) return null;
    return String(new FormData(form.current).get("name"));
  }

  async function submit(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (weixinFields || pending || testing || (scanning && !scanReady)) return;
    setPending(true);
    setFailed(false);
    try {
      const scanPath = scanning && scan ? `/qq/pair/${encodeURIComponent(scan.login_id)}` : undefined;
      const path = scanPath ?? (add ? endpoint(platform) : accountPath(action.account));
      const method = add || scanPath ? "POST" : "PATCH";
      const body = Object.fromEntries(new FormData(event.currentTarget));
      if (editing) {
        if (scanPath) body.channel_id = action.account.id;
        if (body.app_secret === "") delete body.app_secret;
        if (body.private_key === "") delete body.private_key;
        if (body.webhook_secret === "") delete body.webhook_secret;
      }
      const connectorBody = connector && {
        ...(add ? { name: body.name } : {}),
        config: Object.fromEntries(connector.fields.flatMap(field => {
          const value = String(body[field.key] ?? "").trim();
          return value ? [[field.key, value]] : [];
        })),
      };
      const response = await app.request(path, {
        method,
        headers: { "Content-Type": "application/json" }, body: JSON.stringify(connectorBody ?? body),
      });
      if (scanning && response.status === 404) {
        setScan(null);
        setScanFailed(true);
        return;
      }
      await requireSuccess(response);
      if (add && platform === "github_app") editChannel(await response.json());
      else dismiss();
    } catch (error) {
      setFailed((githubFields || connector) && error instanceof ApiError ? error.message : true);
    } finally {
      setPending(false);
      void client.invalidateQueries({ queryKey: app.queryKey("channel-accounts") });
    }
  }
  React.useEffect(() => {
    dialog.current?.showModal();
  }, []);
  return (
    <dialog ref={dialog} className={weixinFields ? "a13n-qq-dialog a13n-weixin-pairing" : "a13n-qq-dialog"}
      aria-labelledby={titleId} aria-describedby={editing ? `${titleId}-description` : undefined}
      onCancel={(event) => { event.preventDefault(); if (!pending) dismiss(); }}>
      {editing && <ChannelEditorHeader account={action.account} label={platformName(platform, text, connectors)}
        text={text} titleId={titleId} />}
      <form ref={form} onSubmit={submit}>
        {add && <h2 id={titleId}>{text.add}</h2>}
        {add && <>
          <label htmlFor={`${titleId}-platform`}>{text.channelType}
            <ChannelSelect id={`${titleId}-platform`} label={text.channelType} container={dialog}
              value={platform} disabled={pending || testing}
              options={[...builtInPlatforms, ...connectors.map(item => item.key)]
                .map(value => ({ value, label: platformName(value, text, connectors), icon: <ChannelIcon platform={value} /> }))}
              onChange={value => { setConnection("idle"); setPlatform(value); }} />
          </label>
          <label>{text.name}<Input name="name" required maxLength={80} disabled={pending} /></label>
        </>}
        {connector?.fields.map(field => (
          <label key={`${connector.key}:${field.key}`}>{text === chinese ? field.label_zh : field.label}
            <Input name={field.key} type={field.secret ? "password" : "text"}
              autoComplete={field.secret ? "new-password" : "off"} required={add && field.required}
              placeholder={editing ? text.keepCurrent : field.key === "broker_url" ? "mqtts://user:password@broker.example.com:8883" : undefined}
              maxLength={4096} disabled={pending} />
          </label>
        ))}
        {githubFields && <>
          {platform === "github" ? (
            <label>{text.githubToken}<Input name="token" type="password" required autoComplete="new-password" /></label>
          ) : <>
            {account && <WebhookPath id={account.id} text={text} />}
            <label>App ID<Input name="app_id" required pattern="[1-9][0-9]{0,19}" readOnly={editing}
              defaultValue={account?.account_id?.split(":")[0]} /></label>
            <label>Installation ID<Input name="installation_id" required pattern="[1-9][0-9]{0,19}" readOnly={editing}
              defaultValue={account?.account_id?.split(":")[1]} /></label>
            <label>{text.privateKey}<Textarea name="private_key" maxLength={16384} required={add} rows={3}
              autoComplete="off" placeholder={editing ? text.keepCurrent : undefined} /></label>
            <label>{text.webhookSecret}<Input name="webhook_secret" type="password" maxLength={1024}
              required={add || account?.state === "webhook_required"} autoComplete="new-password"
              placeholder={account?.state === "webhook" ? text.keepCurrent : undefined} /></label>
          </>}
        </>}
        {qqFields && qqScanAvailable && <label htmlFor={`${titleId}-binding`}>{text.bindingMethod}
          <ChannelSelect id={`${titleId}-binding`} label={text.bindingMethod} container={dialog}
            value={qqMethod} disabled={pending || testing}
            options={[{ value: "scan", label: text.scanQQ }, { value: "manual", label: text.manual }]}
            onChange={value => { setConnection("idle"); setHasSecret(false); setQQMethod(value); }} />
        </label>}
        {qqFields && !scanning && <>
          <label>AppID<Input name="app_id" value={draftAppId}
            onChange={(event) => { setConnection("idle"); setDraftAppId(event.currentTarget.value); }}
            disabled={testing} required maxLength={128} pattern="[A-Za-z0-9_.:@\\-]+" /></label>
          <label>{text.secret}<Input name="app_secret" type="password"
            onChange={(event) => { setConnection("idle"); setHasSecret(Boolean(event.currentTarget.value)); }}
            disabled={testing} required={add || draftAppId !== account?.account_id}
            placeholder={editing ? text.secretPlaceholder : undefined}
            maxLength={4096} autoComplete="new-password" /></label>
        </>}
        {scanning && (scanReady ? (
          <div className="a13n-qq-authorized" role="status">
            <span aria-hidden="true">✓</span>
            <strong>{text.qqScanReady}</strong>
          </div>
        ) : <>
          {!scanFailed && scan?.qr_image ? <>
            <img className="a13n-pairing-qr" src={scan.qr_image} alt={text.qqQR} />
            <p role="status">{text.qqScanHelp}</p>
          </> : <PairingQRPlaceholder text={text} pending={scanAttempt > 0 && !scanFailed}
            requestCode={() => {
              setScanFailed(false);
              setScanAttempt(attempt => attempt + 1);
            }} />}
          {scanFailed && <p role="alert">{text.error}</p>}
        </>)}
        {qqFields && (!scanning || scanReady) && connection !== "idle" &&
          <p className={scanning ? "a13n-qq-test-center" : undefined}
            role={connection === "failed" ? "alert" : "status"}>
            {testing ? text.testing : connection === "success" ? text.testOK : text.testFailed}
          </p>}
        {failed && <p role="alert">{typeof failed === "string" ? failed : text.error}</p>}
        {!weixinFields && <div className="a13n-qq-actions">
          {editing && <Button type="button" className="a13n-channel-delete" variant="destructive-outline"
            disabled={pending || testing} onClick={() => requestDelete(action.account)}>{text.remove}</Button>}
          {qqFields && (!scanning || (scanReady && connection === "failed")) &&
            <Button type="button" variant="outline" disabled={pending || testing || (!scanning && !hasSecret)}
              onClick={() => void testConnection()}>{text.test}</Button>}
          <Button type="button" variant="outline" disabled={pending} onClick={dismiss}>{text.cancel}</Button>
          <Button type="submit" disabled={pending || testing || (scanning && !scanReady)}>
            {text.save}
          </Button>
        </div>}
      </form>
      {weixinFields && <WeixinPairing account={account} readChannelName={readChannelName}
        text={text} dismiss={dismiss} requestDelete={requestDelete} setSaving={setPending} />}
    </dialog>
  );
}

function PairingQRPlaceholder({ text, pending, requestCode }: {
  text: typeof english;
  pending: boolean;
  requestCode: () => void;
}) {
  return (
    <div className="a13n-pairing-qr a13n-pairing-qr-placeholder">
      {pending ? <span role="status">{text.qrLoading}</span>
        : <Button type="button" variant="outline" onClick={requestCode}>{text.getCode}</Button>}
    </div>
  );
}

function WeixinPairing({ account, readChannelName, text, dismiss, requestDelete, setSaving }: {
  account: Account | null;
  readChannelName: () => string | null;
  text: typeof english;
  dismiss: () => void;
  requestDelete: (account: Account) => void;
  setSaving: (saving: boolean) => void;
}) {
  const app = useApp();
  const client = useQueryClient();
  const active = React.useRef<AbortController | null>(null);
  const ticket = React.useRef<string | null>(null);
  const path = account ? `${accountPath(account)}/pair` : "/weixin/pair";
  const [pairing, setPairing] = React.useState<Pairing | null>(null);
  const [pending, setPending] = React.useState(false);
  const [failed, setFailed] = React.useState(false);
  const terminal = ["expired", "verify_code_blocked", "binded_redirect"];

  function cancelTicket(id: string) {
    void app.request(`${path}/${encodeURIComponent(id)}`, { method: "DELETE" }).catch(() => {});
  }

  React.useEffect(() => () => {
    active.current?.abort();
    if (ticket.current) cancelTicket(ticket.current);
  }, []);

  async function run(verifyCode?: string) {
    if (pending) return;
    const abort = new AbortController();
    active.current = abort;
    setPending(true);
    setFailed(false);
    try {
      let current = pairing;
      if (!verifyCode || !current) {
        if (ticket.current) cancelTicket(ticket.current);
        ticket.current = null;
        setPairing(null);
        current = await (await requireSuccess(await app.request(path, { method: "POST" }))).json() as Pairing;
        if (abort.signal.aborted) {
          cancelTicket(current.login_id);
          return;
        }
        ticket.current = current.login_id;
        setPairing(current);
      }
      while (!abort.signal.aborted) {
        const response = await requireSuccess(await app.request(`${path}/status`, {
          method: "POST", headers: { "Content-Type": "application/json" }, signal: abort.signal,
          body: JSON.stringify({ login_id: current.login_id, verify_code: verifyCode }),
        }));
        const { status } = await response.json();
        current = { ...current, status };
        setPairing(current);
        if (status === "confirmed" || terminal.includes(status) || status === "need_verifycode") break;
        verifyCode = undefined;
        await new Promise((resolve) => setTimeout(resolve, 500));
      }
    } catch {
      if (!abort.signal.aborted) setFailed(true);
    } finally {
      if (!abort.signal.aborted) setPending(false);
    }
  }

  async function savePairing() {
    const id = ticket.current;
    if (!id || pending) return;
    const name = account ? undefined : readChannelName();
    if (name === null) return;
    setSaving(true);
    setPending(true);
    setFailed(false);
    try {
      const response = await requireSuccess(await app.request(`${path}/save`, {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ login_id: id, name }),
      }));
      if ((await response.json()).status !== "confirmed") {
        setPairing(current => current && { ...current, status: "expired" });
        return;
      }
      ticket.current = null;
      void client.invalidateQueries({ queryKey: app.queryKey("channel-accounts") });
      dismiss();
    } catch {
      setFailed(true);
    } finally {
      setSaving(false);
      setPending(false);
    }
  }

  const status = pairing?.status;
  const ended = status !== undefined && terminal.includes(status);
  return (
    <>
      {status !== "confirmed" && (pairing && !ended
        ? <img className="a13n-pairing-qr" src={pairing.qr_image} alt={text.qr} />
        : <PairingQRPlaceholder text={text} pending={pending} requestCode={() => void run()} />)}
      {status === "confirmed" && <div className="a13n-qq-authorized" role="status">
        <span aria-hidden="true">✓</span><strong>{text.qqScanReady}</strong>
      </div>}
      {status && status !== "confirmed" && <p role="status">{terminal.includes(status) ? text.pairingExpired :
        status.startsWith("scaned") || status === "need_verifycode" ? text.scanned : text.scan}</p>}
      {status === "need_verifycode" && <form onSubmit={(event) => {
        event.preventDefault();
        void run(String(new FormData(event.currentTarget).get("verify_code")));
      }}>
        <label>{text.verifyCode}<Input name="verify_code" required inputMode="numeric" pattern="[0-9]+" maxLength={16} /></label>
        <Button type="submit" disabled={pending}>{text.verify}</Button>
      </form>}
      {failed && <p role="alert">{text.error}</p>}
      {failed && pairing && !ended && status !== "confirmed" &&
        <Button type="button" variant="outline" disabled={pending} onClick={() => void run()}>{text.getCode}</Button>}
      <div className="a13n-qq-actions">
        {account && <Button className="a13n-channel-delete" variant="destructive-outline" disabled={pending}
          onClick={() => requestDelete(account)}>{text.remove}</Button>}
        <Button variant="outline" disabled={pending && status === "confirmed"} onClick={dismiss}>{text.cancel}</Button>
        <Button disabled={pending || status !== "confirmed"} onClick={() => void savePairing()}>{text.save}</Button>
      </div>
    </>
  );
}

function Channels({ nav }: { nav: React.ReactNode }) {
  const app = useApp();
  const { can, workspace } = useAccess();
  const { i18n } = useTranslation();
  const text = i18n.language.startsWith("zh") ? chinese : english;
  const [action, setAction] = React.useState<Action | null>(null);
  const [deleting, setDeleting] = React.useState<Account | null>(null);
  const query = useQuery({
    queryKey: app.queryKey("channel-accounts"),
    queryFn: async ({ signal }): Promise<Accounts> =>
      (await requireSuccess(await app.request("/accounts", { signal }))).json(),
    refetchInterval: (result) => result.state.data?.accounts.length ? 5000 : false,
  });
  if (query.isPending) return <Loading page />;
  if (!query.data) return <ErrorPage error={query.error} />;
  const { accounts, configured, qq_scan_available, connectors = [] } = query.data;
  const editable = can("write") && !workspace?.archived_at;
  const withCurrentName = (account: Account) => ({
    ...account,
    name: accounts.find(item => item.id === account.id)?.name ?? account.name,
  });
  const editChannel = (account: Account) => setAction({ kind: "edit", account });
  const finishDelete = () => {
    setDeleting(null);
    setAction(null);
  };
  const addChannel = editable ? <Button onClick={() => setAction({ kind: "add" })}>{text.add}</Button> : undefined;
  return (
    <Page title={text.title} actions={configured && accounts.length > 0 ? addChannel : undefined}>
      {nav}
      {query.isError && <p role="alert">{text.error}</p>}
      {!configured ? <Empty title={text.unconfigured} /> : accounts.length === 0 ? (
        <Empty title={text.empty} action={addChannel} />
      ) : (
        <div className="a13n-qq-list">
          <table role="table" aria-label={text.title}>
            <thead>
              <tr>
                <th scope="col">{text.name}</th>
                <th scope="col">{text.channelType}</th>
                <th scope="col">{text.status}</th>
              </tr>
            </thead>
            <tbody role="rowgroup">
              {accounts.map((account) => (
                <tr key={account.id} role="row" data-editable={editable || undefined} tabIndex={editable ? 0 : undefined}
                  onClick={editable ? () => editChannel(account) : undefined}
                  onKeyDown={editable ? (event) => {
                    if (event.key === "Enter" || event.key === " ") {
                      event.preventDefault();
                      editChannel(account);
                    }
                  } : undefined}>
                  <th scope="row" role="rowheader" className="a13n-channel-identity">
                    <strong title={account.name}>{account.name}</strong>
                    {account.account_id && <small title={account.account_id}>{account.account_id}</small>}
                  </th>
                  <td role="cell" data-label={text.channelType}>
                    <span className="a13n-channel-icon-label">
                      <ChannelIcon platform={account.platform} />{platformName(account.platform, text, connectors)}
                    </span>
                  </td>
                  <td role="cell" data-label={text.status}>
                    <ChannelStatus state={account.state} text={text} />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {editable && action && <AccountDialog key={action.kind === "edit" ? action.account.id : "add"}
        action={action.kind === "edit" ? { ...action, account: withCurrentName(action.account) } : action} text={text}
        dismiss={() => setAction(null)} editChannel={editChannel} requestDelete={setDeleting}
        qqScanAvailable={qq_scan_available} connectors={connectors} />}
      {editable && deleting && <DeleteChannelDialog account={withCurrentName(deleting)} text={text}
        dismiss={() => setDeleting(null)} onDeleted={finishDelete} />}
    </Page>
  );
}

function ScopedChannels() {
  const app = useApp();
  const { i18n } = useTranslation();
  const zh = i18n.language.startsWith("zh");
  const [params] = useSearchParams();
  const { "*": childPath } = useParams();
  const routeKey = childPath?.match(/^routes\/([^/]+)\/?$/)?.[1];
  const transcript = /^messages\/?$/.test(childPath ?? "");
  const tab = transcript ? "messages" : routeKey ? "routes" : params.get("tab");
  const base = `/workspace/${app.workspaceId}/apps/${app.appId}/overview`;
  const nav = (
    <nav className="a13n-channel-tabs" aria-label={zh ? "渠道管理" : "Channels views"}>
      <Link to={base} aria-current={tab === "routes" || tab === "messages" ? undefined : "page"}>{zh ? "渠道账号" : "Channel accounts"}</Link>
      <Link to={`${base}?tab=routes`} aria-current={tab === "routes" ? "page" : undefined}>{zh ? "投递路由" : "Delivery routes"}</Link>
      <Link to={`${base}?tab=messages`} aria-current={tab === "messages" ? "page" : undefined}>{messageText(i18n.language).messages}</Link>
    </nav>
  );
  const key = `${app.organizationId}/${app.workspaceId}`;
  if (tab === "messages") {
    return transcript
      ? <ConversationPage key={key} base={base} params={params} language={i18n.language} />
      : <MessagesList key={key} base={base} nav={nav} language={i18n.language} />;
  }
  return tab === "routes" ? <RoutePage key={key} nav={nav} base={base} routeKey={routeKey} /> : <Channels key={key} nav={nav} />;
}

export default {
  bridge: 1,
  pages: [{ id: "overview", label: { en: "Channels", "zh-CN": "渠道" }, component: ScopedChannels }],
};
