# Configure and use Channels

## Configure Service

Channels stores accounts, message history, delivery routes and pending deliveries in Service PostgreSQL. Configure the Service encryption key for bot credentials and private reply data. Service applies the Channels schema migrations when automatic migration is enabled.

Install the same Channels build on every Service process. Use one or more control processes with separate workers, or use the `all` role. Service PostgreSQL coordinates one listener owner per outbound connection across control processes. Workers read channel history and reply through Channels tools. Replies that need a live connection, such as WeCom, go to the control process that owns it.

Share the Service database, Redis, and encryption keys across all processes. For Console QR pairing behind multiple control replicas, route the pairing requests to the same replica until completion. Apply App migrations and drain the previous Channels build before starting the new replicas. [Deployment design](distributed-deployment.md)

### Upgrade from SQLite

1. Stop the old Channels Service process and retain the SQLite file and the existing Service encryption key.
2. Remove the old `[channels]` configuration and any `A13N_CHANNELS__STATE_PATH` environment variable. Leave Service stopped until the import is complete.
3. Install the new Channels package and apply the host and App migrations with `a13n-service --config /path/to/service.toml migrate`.
4. In that Service environment, import the old state with `python -m a13n_channels.import_sqlite --config /path/to/service.toml /var/lib/a13n-channels/channels.sqlite3`. The command imports into empty Channels tables and commits all tables together. Keep the SQLite file as a backup.
5. Start Service with the original encryption key available to open the imported ciphertext.

## Connect a channel

Enable **Channels** under **Settings → Organization → App plugins**. In **Apps → Channels**, select **Add channel**, choose a platform, and enter its credentials or complete pairing. Check the account's connection status before creating a delivery route.

To change an account's display name, open its channel row, select the pencil next to its name, and save the new name.

### QQ bot credentials

In **Apps → Channels → Add channel**, choose **QQ Bot** and enter its name, AppID, and AppSecret. Channels connects to QQ using its outbound Gateway protocol. Open the channel row to manage its credentials. Replacing an AppID requires its matching AppSecret. Ordinary group messages require QQ’s receive-all-messages setting. Guild channels require the corresponding QQ permissions.

### QQ QR binding

Select **Scan QR code** under **QQ Bot**, then click **Get QR code**. Service requests the code from `q.qq.com`. Scan it in the QQ mobile app and approve the binding under QQ's third-party authorization screen.

After authorization, Channels opens a temporary QQ WebSocket to test the credentials. Use **Test connection** to retry and **Save** to add the channel. Service stores the returned credentials in the same encrypted workspace storage used by **Enter credentials**.

### Weixin pairing

For Weixin, choose **Weixin ClawBot** in **Add channel**. Select **Get QR code** in the QR placeholder, then scan and confirm it in Weixin. Enter the verification code if prompted. Fill in the channel name and click **Save** after approving the QR code. To pair a connected channel again, open its row and select **Get QR code**. Weixin supports private text messages and replies to messages with an active reply context.

The Console page manages accounts and their connection status. To remove a QQ or Weixin channel, open its row and choose **Delete** in the editor footer. Confirming stops the connection and permanently deletes the channel and its locally stored messages, including messages from previous bot bindings. When a channel is paired with a different bot, incoming messages and replies use the new bot's identity. Earlier records stay associated with the previous bot. The App API scopes replies to their source conversation. Disabling the App for an organization stops its connections and retains its stored accounts and messages.

### GitHub and GitHub App

Choose **GitHub** to connect a user with a classic personal access token. Grant `notifications` and the repository permissions needed for reading and commenting. The connector polls that user's notifications without marking them as read.

Choose **GitHub App** for signed webhooks. Each channel binds one installation. A GitHub App registration has one callback URL, so dedicate the registration to the installation you connect.

1. Install the App on the selected repositories. Grant **Issues** and **Pull requests** read access for incoming events and write access for commenting.
2. In **Add channel → GitHub App**, enter the App ID, installation ID, PEM private key and a unique, high-entropy webhook secret. Save to open the editor and copy the callback path.
3. In the GitHub App settings, enable webhooks, enter the same secret and set the webhook URL to your public HTTPS origin followed by `/api/v1/app-webhooks/saurlax.channels/github-app/{channel_id}`. Keep SSL verification enabled. [Scope public access to this path](distributed-deployment.md#github-app-ingress).
4. Subscribe to **Issues** (opened), **Issue comment** (created), **Pull request** (opened, ready for review and review requested for the bot), **Pull request review** (submitted) and **Pull request review comment** (created). Save and check the signed ping in GitHub’s recent deliveries. [GitHub webhook event reference](https://docs.github.com/en/webhooks/webhook-events-and-payloads)

**Upgrading an installation** preserves its account, routes and history. Repository polling stops at upgrade. Open any account marked **Webhook secret required**, set the secret and complete steps 3–4. **Webhook configured** means Channels has a secret. Verify connectivity in GitHub. To rotate a secret or key, enter its replacement and leave the other field blank. Update the webhook secret in GitHub at the same time.

For both modes, choose **All**, **Issue** or **Pull Request** under **Sources** and enter repositories as `owner/repo` in **Conversation**. Under **Execution identities**, add a sender mapping for the account using GitHub usernames. Channels stores activity for repositories on enabled, authorized routes. Delivery requires a matching repository and an explicit username match, ignoring case. The mentions filter recognizes the bound login or App slug and review requests assigned to the bot.

Issue and pull request descriptions, comments, reviews and inline comments share the parent conversation, such as `owner/repo#42`. Draft pull requests enter the conversation when marked ready for review. Empty descriptions use the issue or pull request title. Empty reviews record approvals and requests for changes. Channels skips empty comment-only reviews, bot authors and its own messages. The send tool posts a comment on the original issue or pull request. GitHub App replies use short-lived installation tokens.

### Outbound connectors

Choose the platform in **Add channel**, supply the connection credentials, and create a delivery route to a published Agent. Channels keeps one connection per upstream identity in a deployment. Keep the upstream bot or subscription dedicated to this deployment when the platform shares or load-balances events across consumers.

| Platform | Platform setup | Conversation and reply behavior |
| --- | --- | --- |
| [Feishu](https://open.feishu.cn/document/ukTMukTMukTM/uYDNxYjL2QTM24iN0EjN/event-subscription-configure-) | Publish a mainland Feishu custom app with the bot capability. Configure long-connection event delivery for `im.message.receive_v1`, and grant the receive and bot-send permissions for the intended chats. Enter the App ID and App Secret. | Private and group chats, including bot mentions. Delivers text and text extracted from posts. Replies to the original message. |
| [Slack](https://docs.slack.dev/apis/events-api/using-socket-mode/) | Enable Socket Mode. Enter an app-level token with `connections:write` and a bot token with `chat:write`. Subscribe to `app_mention` or the required `message.*` bot events and grant their corresponding scopes. Invite the bot to the channels it needs. | Direct messages and joined channels. Replies in the source Slack thread. App-level sockets share event delivery, so dedicate the Slack app to the intended workspace. |
| [Discord](https://docs.discord.com/developers/events/gateway) | Add the bot to the server and grant View Channel, Send Messages, and Read Message History. Grant Send Messages in Threads for thread replies. Enter the Bot token. To read ordinary unmentioned guild messages, enable Message Content Intent in the Developer Portal and select **All messages** in the route filters. Select **Only @bot** to trigger on guild mentions. DMs remain eligible under either route filter. | Private and guild messages. Guild threads use their native channel IDs. Replies reference the original message and suppress mention notifications. Gateway resume is in-process. |
| [DingTalk](https://open-dingtalk.github.io/developerpedia/docs/learn/stream/protocol/) | Enable a bot for an enterprise application and select Stream Mode. Enter its Client ID and Client Secret. | Delivers private and group bot callbacks. Text replies use the original session webhook. If it expires, send a new message to the bot. |
| [WeCom](https://developer.work.weixin.qq.com/document/path/101463) | Create an intelligent bot with long-connection access and enter its Bot ID and Secret. | Private chats and group events addressed to the bot. Replies use the original callback while its reply window is open and send to the same conversation after it closes. |
| [Telegram](https://core.telegram.org/bots/api#getupdates) | Enter a BotFather token. Stop any other poller and remove any configured webhook before connecting. Telegram's group privacy mode and bot permissions determine which messages are delivered. | Private chats, groups, and forum topics. Topic routes use `chat_id:message_thread_id`. Replies target the original message and topic. Delivers text and media captions. |
| [MQTT](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html) | Enter a connection URL such as `mqtts://user:password@broker.example.com:8883`. The default port is 8883. Percent-encode special characters in credentials, such as `@` as `%40`. Use a public TLS broker and grant the account permission to subscribe to the route's topics and to publish wherever the Agent replies. | Routes use the actual incoming topic, with sender `mqtt`. Payloads are UTF-8. Producers can include a stable JSON `message_id` for deduplication. Retained messages are skipped. Replies are JSON on the original topic or the route’s reply topic. QoS 1 ACK confirms the broker response. Subscribers confirm receipt separately. Clean sessions have no offline backlog. |

The outbound connectors deliver text and use explicit `channel_send_message` calls for replies. Route filters and allowed senders apply before an Agent runs.

For a new MQTT channel, enter the Broker URL in **Add channel**. In the route’s **Sources**, select the MQTT account and enter a topic or filter such as `devices/+/alerts`. Enabled routes supply the broker subscriptions. Channels uses the actual incoming topic as the conversation ID. Leave **MQTT reply topic** blank to reply on that topic, or enter a concrete topic to override it for the route. Channels ignores its own replies on subscribed topics. The `a13n-reply-` message ID prefix with an `in_reply_to` field is reserved for these replies.

Existing MQTT accounts keep their previous subscription filter and default reply topic. A route can add source filters and override that default reply topic.

## Route messages to Agents

1. Connect a channel account in **Apps → Channels**.
2. Open **Delivery routes → Add route** and choose a published Agent and its message sources.
3. Configure filters and execution identities, then save with **Enable route** selected.

New matching messages trigger the target Agent. Channels loads the conversation tools automatically for each routed run. This workflow requires no changes in the Agent editor.

Select a channel account to see its supported conversation types. For chat channels, select an observed conversation ID or enter it directly. Leave the conversation field empty to match every conversation of the selected type. Choosing **All channel accounts** locks both conversation fields to their all-values settings. [GitHub routes](#github-and-github-app) require a matching repository and an allowed sender.

Under **Filters**, choose whether group and guild messages must mention the bot or whether all received messages qualify. This applies across the route's sources. Private messages always pass this filter. New routes in Console default to mentions only. Older routes retain their saved behavior until a route-wide filter is selected. The mention filter applies to the highest-priority matching route.

Choose a different published **Wake Agent** to decide whether a qualifying message reaches the target Agent. Configure the decision criteria in the wake Agent's instructions. Each decision runs in a separate Thread and returns a boolean. A positive decision delivers the original message to the target Agent under its configured Thread policy. A negative or failed decision skips delivery. Open the Wake Agent's decision Thread in Console to inspect the run.

Matching sources are ranked by exact conversation ID, repository, specific account, then specific conversation type. Saving equally specific overlaps is rejected. A paused matching rule prevents fallback to a more general rule. Messages with no enabled matching rule stay in channel storage. Creating or enabling a route does not replay them.

### Execution identities

In **Execution identities**, choose **All senders** from the **Channel account** menu in one row, then choose an identity in that row. To route two QQ accounts under your own identity, add both accounts under **Sources** and choose your identity in the **All senders** row. Account-specific sender mappings take priority. Remove the **All senders** row to accept only listed senders. GitHub always requires a repository source and a named sender mapping.

The identity picker lists workspace members, including users with organization grants, and local service accounts. In a login session, an editor can select a principal with `read` and `run` whose effective workspace verbs are a subset of the editor's. The picker disables unavailable identities. Saving authorizes the selected identities for matching messages and records their current verbs as the maximum. Each wake or target submission intersects that maximum with the principal's live grants. Service applies workspace confinement and the Agent's normal tool and approval policies. A later grant increase takes effect for the route after an eligible editor saves it again.

Existing routes retain their sender allowlists, execution principal and `read`/`run` ceiling. Use **Configure execution identities** to upgrade a route explicitly. A mapping or permission ceiling change invalidates the previous binding, stops its pending channel deliveries and starts fresh managed Threads. Already accepted Service runs keep their original authority.

Each matched message is submitted as one user input. Within a shared Thread, messages can steer a compatible active Run when the resolved execution identity and effective permissions match the Run's. This includes different senders mapped to the same identity through **All senders** or individual mappings. Other messages queue for a new Run under their own execution identity. The route selects one of four Thread policies.

| Policy | Thread scope |
| --- | --- |
| Reuse by conversation (default) | One Thread per execution identity, channel account and conversation. |
| Reuse by sender | One Thread per execution identity and sender within each channel account and conversation. |
| Reuse one Thread | One managed Thread per execution identity across sources. Legacy routes can target a specific existing Thread. |
| New Thread for each message | A separate Session and Thread for every message. |

**Context retention (seconds)** defaults to 3600 for new and existing routes. For Threads created by Channels, the next qualifying message starts a fresh Session once the Thread and its child work have been idle for the configured time. Earlier Sessions remain available in Console. Per-message routes always start fresh, and fixed routes with an explicit Thread ID continue targeting that Thread.

In a route's editor, select **Reset conversations** and confirm to clear that route's Thread bindings and explicit fixed Thread ID immediately. Subsequent deliveries start fresh Threads according to the route's Thread policy. Active Runs and submissions already prepared for retry finish against their original Threads. Earlier Sessions remain available in Console.

A new target Agent resets the route's managed Thread bindings. Changing the Thread destination requires pending deliveries to settle. For a legacy route, assigning a new authorizing user starts fresh managed Threads. An existing fixed Thread ID continues to target that Thread until it is cleared or the route adopts execution identities.

Route changes are serialized with Service input acceptance and the Channels receipt. A delivery can reach Service while its binding is current. Retries reuse the original request and idempotency key.

The Run receives a single text part with `Channel source` metadata followed by `sender_id: message`. The metadata includes the platform, conversation kind, and the adapter's `bot_mentioned` status. The status is `true` when the adapter identified this bot as addressed, `false` when it found no such signal, and `null` when it supplies no mention status. Attachment listings include each file's one-based index, kind, and filename. Use `channel_get_message` for full stored details such as QQ card data and quote metadata.

Channel delivery adds these Harness tools to the target Agent for that run:

- `channel_list_messages` reads recent incoming messages and attachment metadata from the originating conversation.
- `channel_get_message` reads one full stored message, including expanded forwards and structured content.
- `channel_get_attachment` views a QQ image or sticker, or saves a QQ attachment into the Agent Environment.
- `channel_send_message` replies to the message that started the Run. It accepts text or QQ rich content. QQ and Weixin use that message's reply context.

Reads default to the latest channel input in the Run. Use a message ID returned by the tools to select an earlier input when needed. The reply tool selects the triggering message even when later inputs steer the same Run. Assistant text stays in Console. The tools resolve the conversation from the Run's delivery record and require a currently enabled route and account. Failed deliveries and unconfirmed sends appear in route status. A replay of the same send call never resends an unconfirmed reply.

If the target Run fails or is cancelled, Channels sends a short notice in the conversation of the message that started it. This also applies after a Run resumes. The notice uses fixed text for known failure categories and a generic message for other errors. The delivery stays failed. Channels records the send before contacting the platform and skips that attempt during recovery if confirmation is missing.

### Read across channels

In the Agent editor, open **Advanced → Plugins → Add plugin**, choose **Channels**, and publish the Agent configuration. Set **Allowed channels** to a comma-separated list of channel account IDs, or leave it blank to allow all channel accounts in the current workspace for the active tools. Use the Channels App's account IDs. The **Channels Delivery** plugin is loaded automatically by routes.

- `channel_list_accounts` lists readable channel accounts.
- `channel_list_conversations` lists recent conversations for one account.
- `channel_read_messages` reads incoming messages from a selected conversation. Pass the last returned message ID as `before_id` to page backward.
- `channel_read_message` reads one full stored message.
- `channel_read_attachment` views or saves a QQ attachment using a message ID and its one-based attachment index.
- `channel_send_proactive` sends text or rich content to a QQ conversation without an incoming message. Pass the channel account ID, conversation kind, and conversation ID. QQ applies its platform permissions and delivery limits.

The configured Channels tools are available in regular, scheduled, and routed runs with workspace read access. Proactive sends additionally require workspace run access. Routed runs also receive the Channels Delivery tools for replying to the original conversation.

## QQ images, stickers, records, and cards

`channel_send_message` and `channel_send_proactive` accept `text` alone for a plain-text message and `rich` alone for a standalone image. Supply both `text` and an image `rich` object to send the image and its caption in one message. Send voice, video, and files in a separate call from any accompanying text.

| Content | Example `rich` value |
| --- | --- |
| Generated image or sticker | `{"type":"media","path":"/workspace/sticker.gif"}` |
| Image by URL | `{"type":"media","url":"https://example.com/image.png"}` |
| Voice, video, or file | `{"type":"media","kind":"audio","path":"/workspace/reply.wav"}` |
| Markdown with buttons | `{"type":"markdown","content":"**Choose an option**","keyboard":{"id":"TEMPLATE_ID"}}` |
| Markdown template | `{"type":"markdown","custom_template_id":"TEMPLATE_ID","params":[{"key":"title","values":["Status"]}]}` |
| Ark or Embed card | `{"type":"ark","card":{"template_id":23,"kv":[{"key":"#DESC#","value":"Status"}]}}` |

QQ C2C and group sends upload bytes or a URL to obtain a media receipt. Large files use QQ's multipart upload flow. Guild and guild DM media use the image field or an image file. The QQ reply API accepts the same text and rich message objects with HTTPS URLs for media. QQ controls availability of file types, custom cards, keyboards, quotes, and proactive messages for each bot and conversation.

QQ history preserves images, custom sticker markers, emoji labels, audio, video, files, quotes, cards, and forwarded chat records supplied in Gateway events. Attachment URLs stay private. Pass the reported one-based `index` to `channel_get_attachment` to inspect an image or sticker from the latest input. Supply an absolute Environment `save_path` for other attachments or to save a larger image. For older history, pass the attachment's `message_id` and the ID of a Run input from that conversation as `source_message_id`. Temporary QQ links can expire. A fresh message supplies a new link.

When an incoming QQ message has one to four images or stickers totaling at most 10 MiB, Channels includes them with the text as image inputs for a vision-capable target model. The route owner needs current workspace write access to create the image Assets. These Assets follow Service's workspace visibility and retention rules. Messages with more images, unavailable images, or a text-only model still deliver text and attachment metadata. Files, videos, and audio download on demand through `channel_get_attachment`.

Use `reference_message_id` on a reply to quote a stored message from that conversation when QQ supplies a reference identifier. To share a forwarded record's contents, send its text or a Markdown recap. QQ callback buttons and quick menus deliver an interaction to the matching route and use the event's native reply context. The bot needs the interaction intent enabled for those callbacks.

[QQ send API](https://github.com/tencent-connect/bot-docs/blob/main/docs/develop/api-v2/server-inter/message/send-receive/send.md) · [QQ buttons](https://github.com/tencent-connect/bot-docs/blob/main/docs/develop/api-v2/server-inter/message/trans/msg-btn.md) · [QQ SDK media uploads](https://github.com/tencent-connect/qqbot-nodejs/blob/main/USAGE.md#10-媒体上传与发送)
