from django.contrib import admin
from django.urls import path, include, re_path
from django.conf import settings
from django.views.static import serve
from gameRoom.views import health

urlpatterns = [
    path('nqklejbn/', admin.site.urls),
    path('', include('home.urls')),
    path('play/', include('gameRoom.urls')),
    path('login/', include('login.urls')),
    path('healthz/', health, name='health'),
    # Force production media serving
    re_path(r'^media/(?P<path>.*)$', serve, {'document_root': settings.MEDIA_ROOT}),
]
