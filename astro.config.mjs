import { execFileSync } from 'node:child_process';

import starlight from '@astrojs/starlight';
import { defineConfig } from 'astro/config';
import starlightPydocs, { pydocsSidebarGroup } from 'starlight-pydocs';

const revision = process.env.GITHUB_SHA
	?? execFileSync('git', ['rev-parse', 'HEAD'], { encoding: 'utf8' }).trim();

export default defineConfig({
	site: 'https://pysparky.github.io',
	base: '/pysparky-pyspark-helper',
	trailingSlash: 'always',
	integrations: [
		starlight({
			title: 'PySparky PySpark Helper',
			description: 'Legacy PySparky helper documentation and generated Python API reference.',
			social: [
				{
					icon: 'github',
					label: 'GitHub',
					href: 'https://github.com/PySparky/pysparky-pyspark-helper',
				},
			],
			sidebar: [
				{ label: 'Home', link: '/' },
				{
					label: 'Modules',
					items: [
						{ label: 'Data validator', link: '/data_validator/' },
						{ label: 'Debugging', link: '/debug/' },
						{ label: 'Decorators', link: '/decorator/' },
						{ label: 'Enabler', link: '/enabler/' },
						{ label: 'Data quality', link: '/quality/' },
						{ label: 'Schema extensions', link: '/schema_ext/' },
						{ label: 'Spark extensions', link: '/spark_ext/' },
						{ label: 'Utilities', link: '/utils/' },
					],
				},
				{ label: 'Column functions', items: [{ autogenerate: { directory: 'functions' } }] },
				{ label: 'I/O', items: [{ autogenerate: { directory: 'io' } }] },
				{ label: 'Transformations', items: [{ autogenerate: { directory: 'transformations' } }] },
				{ label: 'API reference', link: '/api/' },
				{ label: 'Generated API pages', items: [pydocsSidebarGroup] },
				{
					label: 'About',
					items: [
						{ label: 'Licensing', link: '/about/licensing/' },
						{ label: 'Third-party notices', link: '/about/third-party-notices/' },
						{ label: 'Documentation maintenance', link: '/development/documentation/' },
					],
				},
			],
			plugins: [
				starlightPydocs({
					packages: [
						{
							name: 'pysparky',
							label: 'pysparky 0.1.0 (legacy source)',
							search: ['.'],
							base: 'api/pysparky',
							docstringStyle: 'google',
							sourceLink: {
								host: 'github',
								repo: 'PySparky/pysparky-pyspark-helper',
								ref: revision,
								root: '.',
							},
						},
					],
					runner: {
						command: ['uvx', '--python', '3.11', '--from', 'griffe==2.4.1', 'griffe'],
					},
					inventories: ['python'],
					pythonInventory: false,
					publishInventory: true,
					symbolSearch: true,
					llmsTxt: true,
					pageMarkdown: true,
				}),
			],
		}),
	],
});
