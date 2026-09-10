import './global.css';
import { Providers } from './providers';

export const metadata = {
  title: 'seatlock',
  description: 'Event-driven ticketing -- Phase 1 seat map',
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en">
      <body>
        <Providers>{children}</Providers>
      </body>
    </html>
  );
}
