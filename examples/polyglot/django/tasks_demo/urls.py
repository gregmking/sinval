from django.urls import path

from . import views

urlpatterns = [
    path("whoami", views.whoami),
    path("projects/<uuid:project_id>/tasks", views.list_tasks),
    path("tasks/<uuid:task_id>/done", views.mark_done),
    path("projects/<uuid:project_id>/members/<str:user_id>/remove", views.remove_member),
]
