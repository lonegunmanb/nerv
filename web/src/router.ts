import { createRouter, createWebHistory } from 'vue-router'
import ActionsView from './views/ActionsView.vue'
import TopologyView from './views/TopologyView.vue'
import DirectoriesView from './views/DirectoriesView.vue'
import OverviewView from './views/OverviewView.vue'

export const router = createRouter({
  history: createWebHistory(),
  routes: [
    { path: '/', component: OverviewView },
    { path: '/topology', component: TopologyView },
    { path: '/actions', component: ActionsView },
    { path: '/directories', component: DirectoriesView },
  ],
})
