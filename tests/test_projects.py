"""
Unittests fuer nxrunner.projects.dev.Projects

    python -m unittest tests.test_projects
"""
import os
import subprocess
import tempfile
import unittest

from nwebclient import base
from nwebclient import runner as r
from nxrunner.projects.dev import GitRepo, ProjectDir, Projects


class ProjectsOpTest(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.a = os.path.join(self.tmp.name, 'a')
        self.b = os.path.join(self.tmp.name, 'b')
        os.makedirs(self.a)
        os.makedirs(self.b)
        with open(os.path.join(self.a, 'AGENTS.md'), 'w') as f:
            f.write('x')
        self.runner = Projects({'repos': {'a': self.a, 'b': self.b}})

    def tearDown(self):
        self.tmp.cleanup()

    def test_all(self):
        res = self.runner.execute({'op': 'projects'})
        self.assertTrue(res['success'])
        self.assertEqual([{'name': 'a', 'path': self.a}, {'name': 'b', 'path': self.b}], res['items'])

    def test_with_file(self):
        res = self.runner.execute({'op': 'projects', 'with_file': 'AGENTS.md'})
        self.assertTrue(res['success'])
        self.assertEqual([{'name': 'a', 'path': self.a}], res['items'])


class ProjectNavTest(unittest.TestCase):
    """ Navigationsleiste auf den Seiten eines Projekts """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.project = ProjectDir(self.tmp.name)
        self.project.type = 'demo'

    def tearDown(self):
        self.tmp.cleanup()

    def assert_nav(self, html: str, active: str):
        self.assertEqual(1, html.count('<nav'))
        for part in ('files', 'tasks', 'readme', 'codeserver', 'search', 'metrics'):
            self.assertIn(f'demo={part}', html)
        self.assertRegex(html, r'aria-current="page"[^>]*>' + active + '</a>')

    def test_parts(self):
        for part, active in (('index', 'Projekt'), ('files', 'Files'), ('tasks', 'ToDo'),
                             ('search', 'Search in Files'), ('metrics', 'Metrics'), ('metrics_history', 'Metrics')):
            with self.subTest(part):
                p = base.Page(owner=self.project)
                getattr(self.project, 'part_' + part)(p, {})
                self.assert_nav(str(p), active)

    def test_readme(self):
        self.assert_nav(self.project.page_readme({}), 'ReadMe')


class LocalRepo(GitRepo):
    """ GitRepo ohne GitPython, Remotes und Status per git """

    def __init__(self, path):
        r.BaseJobExecutor.__init__(self, 'demo')
        self.path = path

    def remotes(self):
        lines = self.git_run('remote', '-v').stdout.splitlines()
        return [dict(zip(('name', 'url'), line.split()[:2])) for line in lines if line.endswith('(push)')]

    def status(self):
        return {'branch': 'main', 'commit': None, 'message': None, 'dirty': False, 'staged': [], 'modified': [],
                'untracked': [], 'tracking': None, 'ahead': 0, 'behind': 0}


class GitPageTest(unittest.TestCase):
    """ Seite Git und Push zu allen Remotes, mit lokalen bare-Repos als Remotes """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.path = os.path.join(self.tmp.name, 'work')
        os.makedirs(self.path)
        self.git('init', '-q')
        self.git('symbolic-ref', 'HEAD', 'refs/heads/main')
        self.commit()
        for name in ('one', 'two'):
            self.git('init', '-q', '--bare', self.bare(name))
            self.git('remote', 'add', name, self.bare(name))
        self.repo = LocalRepo(self.path)

    def tearDown(self):
        self.tmp.cleanup()

    def bare(self, name):
        return os.path.join(self.tmp.name, name + '.git').replace('\\', '/')

    def git(self, *args, cwd=None):
        return subprocess.run(['git', *args], cwd=cwd or self.path, check=True, capture_output=True,
                              text=True).stdout.strip()

    def commit(self):
        self.git('-c', 'user.name=t', '-c', 'user.email=t@example.com', '-c', 'commit.gpgsign=false',
                 'commit', '-q', '--allow-empty', '-m', 'x')

    def test_push_to_all(self):
        res = self.repo.execute({'op': 'push_to_all'})
        self.assertTrue(res['success'], res)
        for name in ('one', 'two'):
            self.assertEqual(self.git('rev-parse', 'HEAD'), self.git('rev-parse', 'main', cwd=self.bare(name)))
            self.assertEqual('✓', self.repo.remote_state(name, 'main'))
        self.commit()
        self.assertEqual('↑1', self.repo.remote_state('one', 'main'))

    def test_failed_remote_does_not_stop_others(self):
        self.git('remote', 'set-url', 'one', self.bare('missing'))
        res = self.repo.execute({'op': 'push_to_all'})
        self.assertFalse(res['success'])
        self.assertEqual(['one'], res['failed'])
        self.assertEqual(self.git('rev-parse', 'HEAD'), self.git('rev-parse', 'main', cwd=self.bare('two')))

    def test_push_remote(self):
        self.assertTrue(self.repo.execute({'op': 'push_remote', 'remote': 'two'})['success'])
        self.assertFalse(self.repo.execute({'op': 'push_remote', 'remote': '--mirror'})['success'])
        self.git('checkout', '-q', '--detach')
        self.assertFalse(self.repo.execute({'op': 'push_to_all'})['success'])

    def test_page(self):
        self.git('remote', 'add', 'hub', 'https://user:geheim@github.com/grp/demo.git')
        p = base.Page(owner=self.repo)
        self.repo.part_git(p, {})
        html = str(p)
        self.assertRegex(html, r'aria-current="page"[^>]*>Git</a>')
        for text in ('one.git', 'two.git', 'push_to_all', 'push_remote', 'href="https://github.com/grp/demo"'):
            self.assertIn(text, html)
        self.assertNotIn('geheim', html)


if __name__ == '__main__':
    unittest.main()
