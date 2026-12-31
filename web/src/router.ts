import { createRouter, createWebHistory } from 'vue-router'
import { h } from 'vue'
import DirectoriesView from './views/DirectoriesView.vue'
import OverviewView from './views/OverviewView.vue'

export const router = createRouter({
  history: createWebHistory(),
  routes: [
    { path: '/', component: OverviewView },
    { path: '/topology', component: { render: () => h('main', '反射拓扑') } },
    { path: '/actions', component: { render: () => h('main', '动作与裁决') } },
    { path: '/directories', component: DirectoriesView },
  ],
})
