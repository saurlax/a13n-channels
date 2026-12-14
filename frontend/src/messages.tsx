import {
  React, ApiError, Badge, Button, Empty, ErrorPage, Link, Loading, Page,
  useApp, useInfiniteQuery, useNavigate, useQuery,
} from "@a13n/console";
import { ChannelIcon } from "./channel-icon";

const english = {
  title: "Channels", messages: "Messages", conversation: "Conversation", source: "Source", latest: "Latest message",
  replied: "Replied: ", unconfigured: "Channels storage is not configured.",
  empty: "No conversations yet", emptyTranscript: "No messages in this conversation",
  missing: "Conversation unavailable", earlier: "Load earlier messages", loading: "Loading…",
  earlierError: "Could not load earlier messages. Try again.", refreshError: "Could not refresh messages.",
  more: "Load more", moreError: "Could not load more conversations. Try again.",
  unknownSender: "Unknown sender", attachment: "Attachment", transcript: "Chat transcript",
  kinds: {
    private: "Private chat", group: "Group chat", guild: "Channel", guild_dm: "Guild DM", channel: "Channel",
    thread: "Thread", topic: "MQTT topic", issue: "Issue", pull_request: "Pull request",
  },
};

const chinese: typeof english = {
  title: "渠道", messages: "消息", conversation: "会话", source: "来源", latest: "最近消息",
  replied: "已回复：", unconfigured: "尚未配置渠道存储。",
  empty: "暂无会话", emptyTranscript: "此会话暂无消息",
  missing: "会话不可用", earlier: "加载更早消息", loading: "正在加载…",
  earlierError: "无法加载更早的消息，请重试。", refreshError: "无法刷新消息。",
  more: "加载更多", moreError: "无法加载更多会话，请重试。",
  unknownSender: "未知发送者", attachment: "附件", transcript: "聊天记录",
  kinds: {
    private: "私聊", group: "群聊", guild: "频道", guild_dm: "频道私信", channel: "频道",
    thread: "话题", topic: "MQTT 主题", issue: "Issue", pull_request: "Pull Request",
  },
};

export const messageText = (language: string) => language.startsWith("zh") ? chinese : english;
type Text = typeof english;
type Attachment = { kind: string; filename: string; media_type: string };
type Preview = {
  id: string; direction: "incoming" | "outgoing"; text: string; timestamp: string; attachments: Attachment[];
};
type Message = Preview & { sender_id: string | null; bot_mentioned: boolean | null };
type Conversation = {
  channel_id: string; channel_name: string; platform: string; kind: string;
  conversation_id: string; conversation_name: string | null; account_id: string | null;
};
type Summary = Conversation & { latest_message: Preview };
type ConversationList = {
  configured: boolean; conversations: Summary[]; has_more: boolean; next_cursor: string | null;
};
type Transcript = {
  conversation: Conversation; messages: Message[]; has_more: boolean; next_before: string | null;
};
type TranscriptState = { messages: Message[]; before: string | null; accountId: string | null; generation: number };
type ScrollAnchor = { element: HTMLElement; top: number; scroller: Element };
const MAX_CATCHUP_PAGES = 5;

const platformLabels = {
  qq: "QQ Bot", weixin: "Weixin ClawBot", github: "GitHub", github_app: "GitHub App",
  feishu: "Feishu", slack: "Slack", discord: "Discord", dingtalk: "DingTalk",
  wecom: "WeCom", telegram: "Telegram", mqtt: "MQTT",
};
const chinesePlatforms: Partial<typeof platformLabels> = {
  qq: "QQ 机器人", weixin: "微信 ClawBot", feishu: "飞书", dingtalk: "钉钉", wecom: "企业微信",
};

function platformLabel(platform: string, text: Text) {
  const key = platform as keyof typeof platformLabels;
  return (text === chinese ? chinesePlatforms[key] : undefined) ?? platformLabels[key] ?? platform;
}

function kindLabel(kind: string, text: Text) {
  return Object.hasOwn(text.kinds, kind) ? text.kinds[kind as keyof Text["kinds"]] : kind;
}

function detailParams({ channel_id, kind, conversation_id }: Pick<Conversation, "channel_id" | "kind" | "conversation_id">) {
  return new URLSearchParams({ channel_id, kind, conversation_id });
}

function messageKey(message: Message) {
  return `${message.direction}:${message.id}`;
}

function mergeMessages(previous: Message[], newer: Message[]) {
  const newerIds = new Set(newer.map(messageKey));
  const overlap = previous.findIndex(message => newerIds.has(messageKey(message)));
  return [...previous.slice(0, overlap === -1 ? previous.length : overlap), ...newer];
}

function scrollsVertically(element: HTMLElement | null): element is HTMLElement {
  return !!element && element.scrollHeight > element.clientHeight &&
    ["auto", "scroll", "overlay"].includes(getComputedStyle(element).overflowY);
}

function firstVisibleMessage(transcript: HTMLElement | null, viewport: HTMLDivElement | null): ScrollAnchor | undefined {
  if (!transcript || !document.scrollingElement) return;
  let scroller: Element | null = scrollsVertically(viewport) ? viewport : null;
  for (let parent = transcript.parentElement; !scroller && parent; parent = parent.parentElement) {
    if (scrollsVertically(parent)) scroller = parent;
  }
  scroller ??= document.scrollingElement;
  const clip = scroller === document.scrollingElement ? null : scroller.getBoundingClientRect();
  const viewportTop = Math.max(0, clip?.top ?? 0);
  const viewportBottom = Math.min(window.innerHeight, clip?.bottom ?? window.innerHeight);
  for (const element of transcript.querySelectorAll<HTMLElement>(".a13n-chat-message")) {
    const { top, bottom } = element.getBoundingClientRect();
    if (bottom > viewportTop && top < viewportBottom) return { element, top, scroller };
  }
}

function Source({ conversation, text }: { conversation: Conversation; text: Text }) {
  return <span className="a13n-channel-icon-label" title={platformLabel(conversation.platform, text)}>
    <ChannelIcon platform={conversation.platform} /><span>{conversation.channel_name}</span>
  </span>;
}

export function MessagesList({ base, nav, language }: { base: string; nav: React.ReactNode; language: string }) {
  const app = useApp();
  const navigate = useNavigate();
  const text = messageText(language);
  const date = new Intl.DateTimeFormat(language, { dateStyle: "medium", timeStyle: "short" });
  const fetchList = async (signal: AbortSignal, cursor?: string): Promise<ConversationList> => {
    const params = new URLSearchParams({ limit: "200" });
    if (cursor) params.set("cursor", cursor);
    return (await app.request(`/conversations?${params}`, { signal })).json();
  };
  const query = useInfiniteQuery({
    queryKey: app.queryKey("channel-conversations"),
    initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam, signal }) => fetchList(signal, pageParam),
    getNextPageParam: lastPage => lastPage.has_more ? lastPage.next_cursor ?? undefined : undefined,
    refetchInterval: 5000,
  });
  const items = new Map<string, Summary>();
  for (const page of query.data?.pages ?? []) {
    for (const item of page.conversations) {
      const key = JSON.stringify([item.channel_id, item.account_id, item.kind, item.conversation_id]);
      if (!items.has(key)) items.set(key, item);
    }
  }

  return <Page title={text.title}>
    {nav}
    {query.isPending ? <Loading /> : !query.data ? <ErrorPage error={query.error} /> : <>
      {query.isRefetchError && <p className="a13n-msg-notice" role="status">{text.refreshError}</p>}
      {!query.data.pages[0]?.configured ? <Empty title={text.unconfigured} /> : items.size === 0 ? <Empty title={text.empty} /> :
        <><div className="a13n-qq-list a13n-msg-list">
          <table role="table" aria-label={text.messages}>
            <thead><tr><th scope="col">{text.conversation}</th><th scope="col">{text.source}</th>
              <th scope="col">{text.latest}</th></tr></thead>
            <tbody role="rowgroup">
              {Array.from(items, ([key, item]) => {
                const href = `${base}/messages?${detailParams(item)}`;
                const message = item.latest_message;
                const preview = message.text.trim() || message.attachments.map(file => file.filename || text.attachment).join(", ");
                return <tr key={key} role="row" data-editable
                  onClick={event => {
                    if (event.defaultPrevented || (event.target as HTMLElement).closest("a")) return;
                    navigate(href);
                  }}>
                  <th scope="row" role="rowheader" className="a13n-msg-identity">
                    <div className="a13n-msg-name">
                      <strong><Link to={href}
                        onKeyDown={event => {
                          if (event.key !== " ") return;
                          event.preventDefault();
                          navigate(href);
                        }}>{item.conversation_name ?? item.conversation_id}</Link></strong>
                      <Badge variant="secondary">{kindLabel(item.kind, text)}</Badge>
                    </div>
                    {item.conversation_name && <small>{item.conversation_id}</small>}
                  </th>
                  <td role="cell" data-label={text.source}><Source conversation={item} text={text} /></td>
                  <td role="cell" data-label={text.latest} className="a13n-msg-latest">
                    <div className="a13n-msg-preview" title={preview}>
                      {message.direction === "outgoing" && <span>{text.replied}</span>}{preview}
                    </div>
                    <time dateTime={message.timestamp}>{date.format(new Date(message.timestamp))}</time>
                  </td>
                </tr>;
              })}
            </tbody>
          </table>
        </div>
        {query.hasNextPage && <div className="a13n-msg-more">
          <Button variant="outline" size="sm" disabled={query.isFetching} onClick={() => void query.fetchNextPage()}>
            {query.isFetchingNextPage ? text.loading : text.more}
          </Button>
          {query.isFetchNextPageError && <p className="a13n-msg-notice" role="status">{text.moreError}</p>}
        </div>}</>}
    </>}
  </Page>;
}

function ChatMessageBubble({ message, channelName, time, text }: {
  message: Message; channelName: string; time: Intl.DateTimeFormat; text: Text;
}) {
  const incoming = message.direction === "incoming";
  return <article className="a13n-chat-message" data-direction={message.direction}>
    <div className="a13n-chat-caption">
      <span>{incoming ? message.sender_id || text.unknownSender : channelName}</span>
      {incoming && message.bot_mentioned && <Badge variant="info" size="sm">@bot</Badge>}
      <time dateTime={message.timestamp}>{time.format(new Date(message.timestamp))}</time>
    </div>
    <div className="a13n-chat-bubble">
      {message.text && <p>{message.text}</p>}
      {incoming && message.attachments.length > 0 && <ul className="a13n-chat-attachments">
        {message.attachments.map((file, index) => <li key={index}>
          <span title={file.media_type}>{file.filename || text.attachment}</span>
        </li>)}
      </ul>}
    </div>
  </article>;
}

function ChatShell({ back, text, conversation, viewport, children }: {
  back: string; text: Text; conversation?: Conversation; viewport?: React.Ref<HTMLDivElement>; children: React.ReactNode;
}) {
  const title = conversation?.conversation_name ?? conversation?.conversation_id ?? text.conversation;
  return <div className="a13n-chat-shell">
    <header className="a13n-chat-header">
      <div className="a13n-chat-header-inner">
        <Link to={back} className="a13n-chat-back">
          <svg width="13" height="13" viewBox="0 0 16 16" fill="none" aria-hidden="true">
            <path d="M13 8H3m5-5L3 8l5 5" stroke="currentColor" strokeWidth="1.5"
              strokeLinecap="round" strokeLinejoin="round" />
          </svg>
          {text.messages}
        </Link>
        <h1 title={title}>{title}</h1>
        {conversation && <div className="a13n-chat-meta">
          <Source conversation={conversation} text={text} />
          <Badge variant="secondary">{kindLabel(conversation.kind, text)}</Badge>
          <code title={conversation.conversation_id}>{conversation.conversation_id}</code>
        </div>}
      </div>
    </header>
    <div className="a13n-chat-viewport" ref={viewport}>
      <div className="a13n-chat-content">{children}</div>
    </div>
  </div>;
}

export function ConversationPage({ base, params, language }: {
  base: string; params: URLSearchParams; language: string;
}) {
  const channel_id = params.get("channel_id") ?? "";
  const kind = params.get("kind") ?? "";
  const conversation_id = params.get("conversation_id") ?? "";
  const back = `${base}?tab=messages`;
  const text = messageText(language);
  if (!/^[A-Za-z0-9_-]{1,128}$/.test(channel_id) || !kind || kind.length > 32 ||
      !conversation_id || conversation_id.length > 512) {
    return <ChatShell back={back} text={text}>
      <Empty title={text.missing} />
    </ChatShell>;
  }
  const selection = detailParams({ channel_id, kind, conversation_id });
  return <TranscriptPage key={selection.toString()} selection={selection} back={back} language={language} />;
}

function TranscriptPage({ selection, back, language }: {
  selection: URLSearchParams; back: string; language: string;
}) {
  const app = useApp();
  const text = messageText(language);
  const [history, setHistory] = React.useState<TranscriptState>();
  const [loadingEarlier, setLoadingEarlier] = React.useState(false);
  const [earlierError, setEarlierError] = React.useState(false);
  const newest = React.useRef<string | undefined>(undefined);
  const activeAccountId = React.useRef<string | null | undefined>(undefined);
  const historyGeneration = React.useRef(0);
  const earlierRequest = React.useRef<AbortController | null>(null);
  const viewport = React.useRef<HTMLDivElement>(null);
  const transcript = React.useRef<HTMLElement>(null);
  const prependAnchor = React.useRef<ScrollAnchor | undefined>(undefined);
  const tail = React.useRef<HTMLDivElement>(null);
  const following = React.useRef(true);
  const lastScrolled = React.useRef<string | undefined>(undefined);
  const failedMissing = (error: unknown) => error instanceof ApiError && error.status === 404;
  const fetchPage = async (signal: AbortSignal, before?: string, accountId?: string | null): Promise<Transcript> => {
    const params = new URLSearchParams(selection);
    if (before) params.set("before", before);
    if (accountId) params.set("account_id", accountId);
    return (await app.request(`/conversations/messages?${params}`, { signal })).json();
  };
  const query = useQuery({
    queryKey: app.queryKey("conversation-messages", selection.toString()),
    queryFn: async ({ signal }) => {
      const latest = await fetchPage(signal);
      const accountId = latest.conversation.account_id;
      const anchor = accountId === activeAccountId.current ? newest.current : undefined;
      const pages = [latest.messages];
      let page = latest;
      // If a burst fills the latest page, bridge the gap back to the loaded transcript.
      for (let count = 0;
        count < MAX_CATCHUP_PAGES && anchor && accountId === activeAccountId.current && page.next_before &&
          !page.messages.some(message => messageKey(message) === anchor);
        count++
      ) {
        try {
          const earlier = await fetchPage(signal, page.next_before, accountId);
          if (earlier.conversation.account_id !== accountId || accountId !== activeAccountId.current) break;
          page = earlier;
          pages.unshift(page.messages);
        } catch (error) {
          // The account can change after the first response and before a guarded catch-up request.
          if (!failedMissing(error)) throw error;
          break;
        }
      }
      const messages = pages.flat();
      return {
        ...latest, messages, next_before: page.next_before,
        connected: !anchor || messages.some(message => messageKey(message) === anchor),
      };
    },
    refetchInterval: ({ state }) => failedMissing(state.error) ? false : 5000,
    retry: (failures, error) => !failedMissing(error) && failures < 2,
  });

  React.useEffect(() => () => earlierRequest.current?.abort(), []);
  React.useLayoutEffect(() => {
    const latest = query.data;
    if (!latest) return;
    const accountId = latest.conversation.account_id;
    const accountChanged = activeAccountId.current !== accountId;
    if (accountChanged || !latest.connected) {
      const generation = ++historyGeneration.current;
      earlierRequest.current?.abort();
      earlierRequest.current = null;
      setLoadingEarlier(false);
      setEarlierError(false);
      prependAnchor.current = undefined;
      newest.current = undefined;
      if (accountChanged) {
        following.current = true;
        lastScrolled.current = undefined;
      }
      activeAccountId.current = accountId;
      setHistory({ messages: latest.messages, before: latest.next_before, accountId, generation });
      return;
    }
    setHistory(current => current && {
      ...current,
      messages: mergeMessages(current.messages, latest.messages),
      before: current.messages.length ? current.before : latest.next_before,
    });
  }, [query.data]);

  React.useLayoutEffect(() => {
    const anchor = prependAnchor.current;
    prependAnchor.current = undefined;
    if (anchor?.element.isConnected) {
      anchor.scroller.scrollTop += anchor.element.getBoundingClientRect().top - anchor.top;
    }
  }, [history]);

  const conversation = query.data?.conversation;
  const currentHistory = history?.accountId === conversation?.account_id ? history : undefined;
  const messages = currentHistory?.messages ?? [];
  const lastMessage = messages.at(-1);
  const lastKey = lastMessage && messageKey(lastMessage);
  React.useLayoutEffect(() => {
    newest.current = lastKey;
    if (lastKey && lastScrolled.current !== lastKey && following.current && viewport.current) {
      viewport.current.scrollTop = viewport.current.scrollHeight;
    }
    lastScrolled.current = lastKey;
  }, [lastKey]);
  React.useEffect(() => {
    if (!tail.current) return;
    const root = scrollsVertically(viewport.current) ? viewport.current : null;
    const observer = new IntersectionObserver(([entry]) => { following.current = entry.isIntersecting; }, { root });
    observer.observe(tail.current);
    return () => observer.disconnect();
  }, [currentHistory?.messages]);

  async function loadEarlier() {
    if (!currentHistory?.before || earlierRequest.current) return;
    const requestGeneration = currentHistory.generation;
    const requestedBefore = currentHistory.before;
    const controller = new AbortController();
    earlierRequest.current = controller;
    setLoadingEarlier(true);
    setEarlierError(false);
    try {
      const page = await fetchPage(controller.signal, requestedBefore, currentHistory.accountId);
      if (controller.signal.aborted || historyGeneration.current !== requestGeneration ||
          activeAccountId.current !== page.conversation.account_id) return;
      prependAnchor.current = firstVisibleMessage(transcript.current, viewport.current);
      setHistory(current => {
        if (!current || current.generation !== requestGeneration || current.before !== requestedBefore ||
            current.accountId !== page.conversation.account_id) return current;
        return { ...current, messages: mergeMessages(page.messages, current.messages), before: page.next_before };
      });
    } catch {
      if (!controller.signal.aborted) setEarlierError(true);
    } finally {
      if (earlierRequest.current === controller) earlierRequest.current = null;
      if (!controller.signal.aborted) setLoadingEarlier(false);
    }
  }

  const missing = failedMissing(query.error);
  const time = new Intl.DateTimeFormat(language, { hour: "numeric", minute: "2-digit" });
  const day = new Intl.DateTimeFormat(language, { dateStyle: "long" });
  return <ChatShell back={back} text={text} conversation={conversation} viewport={viewport}>
    {missing ? <Empty title={text.missing} /> : query.isPending ? <Loading /> :
      !conversation ? <ErrorPage error={query.error} /> : <>
        {query.isError && <p className="a13n-msg-notice" role="status">{text.refreshError}</p>}
        {!currentHistory ? <Loading /> : messages.length === 0 ? <Empty title={text.emptyTranscript} /> :
          <section className="a13n-chat-transcript" ref={transcript} aria-label={text.transcript}>
            {currentHistory.before && <div className="a13n-chat-earlier">
              <Button variant="outline" size="sm" disabled={loadingEarlier} onClick={loadEarlier}>
                {loadingEarlier ? text.loading : text.earlier}
              </Button>
              {earlierError && <p className="a13n-msg-notice" role="status">{text.earlierError}</p>}
            </div>}
            {messages.map((message, index) => {
              const date = day.format(new Date(message.timestamp));
              const previous = index > 0 ? day.format(new Date(messages[index - 1].timestamp)) : null;
              return <React.Fragment key={messageKey(message)}>
                {date !== previous && <div className="a13n-chat-date">{date}</div>}
                <ChatMessageBubble message={message} channelName={conversation.channel_name} time={time} text={text} />
              </React.Fragment>;
            })}
            <div ref={tail} className="a13n-chat-tail" aria-hidden="true" />
          </section>}
      </>}
  </ChatShell>;
}
