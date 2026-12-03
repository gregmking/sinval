// The sinval documentation site: https://gregmking.github.io/sinval/
import starlight from '@astrojs/starlight';
import { defineConfig } from 'astro/config';
import starlightLinksValidator from 'starlight-links-validator';
import starlightTypeDoc, { typeDocSidebarGroup } from 'starlight-typedoc';

// Every published package, in the order a reader meets them.
const PACKAGES = [
  'core',
  'pg',
  'server',
  'fastify',
  'client',
  'tanstack-query',
  'react-query',
  'vue-query',
  'rtk-query',
  'swr',
  'broker-redis',
  'standalone',
];

const GITHUB = 'https://github.com/gregmking/sinval';

export default defineConfig({
  site: 'https://gregmking.github.io',
  base: '/sinval',
  trailingSlash: 'always',
  integrations: [
    starlight({
      title: 'sinval',
      description:
        'Tells browsers when the PostgreSQL rows they show have changed, without missing a commit, leaking across tenants, or flooding the database with refetches.',
      social: [{ icon: 'github', label: 'GitHub', href: GITHUB }],
      editLink: { baseUrl: `${GITHUB}/edit/main/website/` },
      lastUpdated: true,
      plugins: [
        starlightLinksValidator({ errorOnLocalLinks: true }),
        starlightTypeDoc({
          entryPoints: PACKAGES.map((name) => `../packages/${name}`),
          output: 'reference/api',
          sidebar: { label: 'API', collapsed: true },
          typeDoc: {
            entryPointStrategy: 'packages',
            packageOptions: {
              entryPoints: ['src/index.ts'],
              excludeInternal: true,
              excludePrivate: true,
            },
            gitRevision: 'main',
            sourceLinkTemplate: `${GITHUB}/blob/{gitRevision}/{path}#L{line}`,
            readme: 'none',
            entryFileName: 'index',
          },
        }),
      ],
      sidebar: [
        {
          label: 'Getting started',
          items: ['introduction', 'installation', 'quick-start'],
        },
        {
          label: 'Concepts',
          items: [
            'concepts/how-it-works',
            'concepts/contracts-and-scopes',
            'concepts/delivery-and-resume',
            'concepts/epochs',
            'concepts/tenancy-and-authorization',
            'concepts/guarantees',
          ],
        },
        {
          label: 'Server guides',
          items: [
            'guides/fastify',
            'guides/web-handler',
            'guides/emitting-from-sql',
            'guides/standalone-service',
            'guides/scaling-out',
          ],
        },
        {
          label: 'Client guides',
          items: [
            'guides/tanstack-query',
            'guides/rtk-query',
            'guides/swr',
            'guides/other-caches',
            'guides/streams-to-committed-rows',
          ],
        },
        {
          label: 'Operations',
          items: ['operations/deployment', 'operations/monitoring', 'operations/troubleshooting'],
        },
        {
          label: 'Reference',
          items: [
            'reference/sql-functions',
            'reference/cli',
            'reference/standalone-configuration',
            'reference/protocol',
            typeDocSidebarGroup,
          ],
        },
        { label: 'Design', items: ['design'] },
      ],
    }),
  ],
});
