import './global.css';
import type { Metadata } from 'next';
import { DM_Sans, Fraunces } from 'next/font/google';
import { Providers } from './providers';
import { SiteHeader } from '@/components/site-header';

const body = DM_Sans({ subsets: ['latin'], variable: '--nf-body', display: 'swap' });
const display = Fraunces({ subsets: ['latin'], variable: '--nf-display', display: 'swap' });

export const metadata: Metadata = {
  title: 'seatlock — live seat booking',
  description: 'Pick your seats in real time. Held, paid and confirmed through an event-driven pipeline.',
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en" className={`${body.variable} ${display.variable}`}>
      <body>
        <Providers>
          <SiteHeader />
          {children}
        </Providers>
      </body>
    </html>
  );
}
