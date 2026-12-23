import * as React from "react";
import { Link } from "react-router";

export { React, Link };
export { useNavigate, useParams, useSearchParams } from "react-router";
export { useInfiniteQuery, useQuery, useQueryClient } from "@tanstack/react-query";
export { Button, ChoiceField, FormField, Input, Select, SelectItem, SelectPopup, SelectTrigger, SelectValue, Switch } from "a13n-ui";

export class ApiError extends Error {}
export const useTranslation = () => ({ i18n: { language: "en" } });
export const useApp = () => ({
  workspaceId: "w", organizationId: "o", appId: "saurlax.channels",
  queryKey: (...parts) => ["w", ...parts],
  request: async (path, options) => {
    const result = await window.channelFixture(path, options?.signal, options);
    return { ok: true, json: async () => result };
  },
});
export const Page = ({ title, back, backLabel, className, children }) => <main className={className}>
  {back && <Link to={back}>{backLabel}</Link>}<h1>{title}</h1>{children}
</main>;
export const Badge = ({ children }) => <span>{children}</span>;
export const Empty = ({ title }) => <p>{title}</p>;
export const Loading = () => <p>Loading</p>;
export const ErrorPage = ({ error }) => <p>{String(error)}</p>;
export const useAccess = () => ({ can: () => window.channelCanEdit !== false, workspace: {} });
export const useToast = () => ({ add: () => {} });
export const Textarea = null;

