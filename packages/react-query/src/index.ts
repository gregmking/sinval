// Everything framework-neutral lives in @sinvaljs/tanstack-query; this package adds the React
// provider and hooks. Imports from @sinvaljs/react-query keep working unchanged.
export * from '@sinvaljs/tanstack-query';
export { SinvalProvider, useSinvalBridge, useSinvalCutover, useSinvalStatus } from './react.js';
