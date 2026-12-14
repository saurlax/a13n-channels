import * as React from "react";
import { Link } from "react-router";

export { React, Link };
export { useNavigate, useParams, useSearchParams } from "react-router";
export { useInfiniteQuery, useQuery, useQueryClient } from "@tanstack/react-query";

export class ApiError extends Error {}
export const useTranslation = () => ({ i18n: { language: "en" } });
export const useApp = () => ({
  workspaceId: "w", organizationId: "o", appId: "saurlax.channels",
  queryKey: (...parts) => ["w", ...parts],
  request: async (path, { signal }) => ({ json: async () => window.channelFixture(path, signal) }),
});
export const Page = ({ title, back, backLabel, className, children }) => <main className={className}>
  {back && <Link to={back}>{backLabel}</Link>}<h1>{title}</h1>{children}
</main>;
export const Badge = ({ children }) => <span>{children}</span>;
export const Button = ({ children, disabled, onClick }) => <button disabled={disabled} onClick={onClick}>{children}</button>;
export const Empty = ({ title }) => <p>{title}</p>;
export const Loading = () => <p>Loading</p>;
export const ErrorPage = ({ error }) => <p>{String(error)}</p>;
export const ChoiceField = null, FormField = null, Input = null, Select = null, SelectItem = null,
  SelectPopup = null, SelectTrigger = null, SelectValue = null, Switch = null, Textarea = null,
  useAccess = null, useToast = null;

