import { useState } from "react";
import QRCode from "qrcode";
import { BrandLogo } from "@/components/BrandLogo";
import { useAuth } from "@/contexts/AuthContext";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import type { CognitoAuthResult } from "@/api/auth";

type Step =
  | { kind: "login" }
  | { kind: "newPassword"; session: string; username: string }
  | { kind: "mfaCode"; session: string; username: string }
  | { kind: "mfaSetup"; session: string; username: string; secret: string; qr: string };

const ISSUER = "Baton";

function errorText(err: unknown, fallback: string): string {
  return err instanceof Error ? err.message : fallback;
}

export function LoginPage() {
  const { login, completeNewPassword, submitMfaCode, startMfaSetup, finishMfaSetup } = useAuth();
  const [step, setStep] = useState<Step>({ kind: "login" });
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [newPassword, setNewPassword] = useState("");
  const [confirmPassword, setConfirmPassword] = useState("");
  const [code, setCode] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);

  /** Move to whatever Cognito asks for next; a result with tokens signs the user in. */
  const advance = async (result: CognitoAuthResult, user: string) => {
    setCode("");
    const session = result.Session || "";
    switch (result.ChallengeName) {
      case "NEW_PASSWORD_REQUIRED":
        setStep({ kind: "newPassword", session, username: user });
        break;
      case "SOFTWARE_TOKEN_MFA":
        setStep({ kind: "mfaCode", session, username: user });
        break;
      case "MFA_SETUP": {
        const setup = await startMfaSetup(session);
        const label = encodeURIComponent(`${ISSUER}:${user}`);
        const uri = `otpauth://totp/${label}?secret=${setup.secret}&issuer=${ISSUER}`;
        // Rendered locally: the secret never leaves the browser.
        const qr = await QRCode.toDataURL(uri, { margin: 1, width: 200 });
        setStep({ kind: "mfaSetup", session: setup.session, username: user, secret: setup.secret, qr });
        break;
      }
      default:
        if (!result.AuthenticationResult) {
          throw new Error(`Unsupported sign-in step: ${result.ChallengeName ?? "unknown"}`);
        }
    }
  };

  const run = async (e: React.FormEvent, fallback: string, action: () => Promise<void>) => {
    e.preventDefault();
    setError(null);
    setLoading(true);
    try {
      await action();
    } catch (err) {
      setError(errorText(err, fallback));
    } finally {
      setLoading(false);
    }
  };

  const handleLogin = (e: React.FormEvent) =>
    run(e, "Login failed", async () => {
      await advance(await login(username, password), username);
    });

  const handleNewPassword = (e: React.FormEvent) =>
    run(e, "Password change failed", async () => {
      if (step.kind !== "newPassword") return;
      if (newPassword !== confirmPassword) throw new Error("Passwords do not match");
      if (newPassword.length < 12) throw new Error("Password must be at least 12 characters");
      await advance(await completeNewPassword(step.session, step.username, newPassword), step.username);
    });

  const handleMfaCode = (e: React.FormEvent) =>
    run(e, "Verification failed", async () => {
      if (step.kind !== "mfaCode") return;
      await advance(await submitMfaCode(step.session, step.username, code.trim()), step.username);
    });

  const handleMfaSetup = (e: React.FormEvent) =>
    run(e, "Verification failed", async () => {
      if (step.kind !== "mfaSetup") return;
      await advance(await finishMfaSetup(step.session, step.username, code.trim()), step.username);
    });

  const codeInput = (
    <div className="space-y-2">
      <Label htmlFor="mfaCode">6-digit code</Label>
      <Input
        id="mfaCode"
        inputMode="numeric"
        autoComplete="one-time-code"
        pattern="[0-9]{6}"
        maxLength={6}
        value={code}
        onChange={(e) => setCode(e.target.value.replace(/\D/g, ""))}
        placeholder="123456"
        required
        autoFocus
      />
    </div>
  );

  const errorLine = error && <p className="text-sm text-destructive">{error}</p>;

  return (
    <div className="min-h-screen bg-background flex items-center justify-center pb-[25vh]">
      <div className="w-full max-w-sm space-y-6">
        <div className="text-center">
          <BrandLogo size="lg" />
        </div>

        <div className="rounded-lg border bg-card p-6 shadow-sm space-y-4">
          {step.kind === "login" && (
            <form onSubmit={handleLogin} className="space-y-4">
              <div className="space-y-2">
                <Label htmlFor="username">Username</Label>
                <Input
                  id="username"
                  type="text"
                  autoComplete="username"
                  value={username}
                  onChange={(e) => setUsername(e.target.value)}
                  placeholder="Enter your username"
                  required
                  autoFocus
                />
              </div>
              <div className="space-y-2">
                <Label htmlFor="password">Password</Label>
                <Input
                  id="password"
                  type="password"
                  autoComplete="current-password"
                  value={password}
                  onChange={(e) => setPassword(e.target.value)}
                  placeholder="Enter your password"
                  required
                />
              </div>
              {errorLine}
              <Button type="submit" className="w-full" disabled={loading}>
                {loading ? "Signing in..." : "Sign in"}
              </Button>
            </form>
          )}

          {step.kind === "newPassword" && (
            <form onSubmit={handleNewPassword} className="space-y-4">
              <p className="text-sm text-muted-foreground">You must set a new password to continue.</p>
              <div className="space-y-2">
                <Label htmlFor="newPassword">New Password</Label>
                <Input
                  id="newPassword"
                  type="password"
                  autoComplete="new-password"
                  value={newPassword}
                  onChange={(e) => setNewPassword(e.target.value)}
                  placeholder="At least 12 characters"
                  required
                  autoFocus
                />
              </div>
              <div className="space-y-2">
                <Label htmlFor="confirmPassword">Confirm Password</Label>
                <Input
                  id="confirmPassword"
                  type="password"
                  autoComplete="new-password"
                  value={confirmPassword}
                  onChange={(e) => setConfirmPassword(e.target.value)}
                  placeholder="Confirm new password"
                  required
                />
              </div>
              {errorLine}
              <Button type="submit" className="w-full" disabled={loading}>
                {loading ? "Setting password..." : "Set Password"}
              </Button>
            </form>
          )}

          {step.kind === "mfaCode" && (
            <form onSubmit={handleMfaCode} className="space-y-4">
              <p className="text-sm text-muted-foreground">
                Enter the code from your authenticator app.
              </p>
              {codeInput}
              {errorLine}
              <Button type="submit" className="w-full" disabled={loading || code.length !== 6}>
                {loading ? "Verifying..." : "Verify"}
              </Button>
            </form>
          )}

          {step.kind === "mfaSetup" && (
            <form onSubmit={handleMfaSetup} className="space-y-4">
              <p className="text-sm text-muted-foreground">
                Two-step verification is required. Scan this code with an authenticator app
                (Google Authenticator, 1Password, Microsoft Authenticator, ...), then enter the
                6-digit code it shows.
              </p>
              <div className="flex justify-center">
                <img src={step.qr} alt="Authenticator QR code" width={200} height={200} className="rounded bg-white p-1" />
              </div>
              <div className="space-y-1">
                <p className="text-xs text-muted-foreground">Or enter this key manually:</p>
                <code className="block break-all rounded bg-muted px-2 py-1 text-xs select-all">{step.secret}</code>
              </div>
              {codeInput}
              {errorLine}
              <Button type="submit" className="w-full" disabled={loading || code.length !== 6}>
                {loading ? "Verifying..." : "Turn on and sign in"}
              </Button>
            </form>
          )}

          {step.kind !== "login" && (
            <button
              type="button"
              className="w-full text-center text-xs text-muted-foreground underline hover:text-foreground"
              onClick={() => {
                setStep({ kind: "login" });
                setError(null);
                setCode("");
              }}
            >
              Back to sign in
            </button>
          )}
        </div>
      </div>
    </div>
  );
}
